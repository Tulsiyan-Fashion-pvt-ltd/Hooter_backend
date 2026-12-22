from catalog.products import mongodb
from catalog.products import mariadb
from catalog.categories import mongodb as category_mongodb
from catalog.products.helper import create_usku
from brand.auth import mariadb as brand_sql
from catalog.images import mariadb as imagesql
import asyncio
from config import _product_image_bucket
from traceback import print_exc
import s3
from .authorize import product_access_required, product_access
from . import models
import math
from .channels.shopify import helper
from integrations.sales_channels.shopify.stores import mariadb as shopify_db
from typing import Literal
from asyncmy.cursors import DictCursor



async def upload_product(ctx:dict, brand_id: str, type_id: str, product: dict[Literal[
                                                            'product_title', 
                                                            'product_desc',
                                                            'brand_name'], any]) -> int:
    """Create product
    
    Returns:
        product_id(int)
    """
    async with ctx['pool'].acquire() as connection:
        async with connection.cursor(cursor=DictCursor) as cursor:
            category_name = (await category_mongodb.Client(ctx).fetch.category_name(type_id))['name']
            product_sql = mariadb.Client(cursor=cursor)
            product_id = await product_sql.insert.product(product, type_id, category_name, brand_id)
            return product_id





async def create_product(brand_id, listing_attributes: dict, category_attributes: dict, category_id: str, ctx: dict| None = None) -> tuple[dict, int]:
    """
    Upload single product in the system


    RETURNS:
        - `tuple[{"status": "successful", "message": "product upload completed", "usku_id": usku_id}, rest_status_code]`
    """
    '''CHECKIGN CATEGORY ID'''
    category_mongo_request = await category_mongodb.Client(ctx).fetch.category_name(category_id)
    type_name = category_mongo_request.get('name')
    if not type_name:
        return {"error": "invalid request", "message": "type id is incorrect"}, 400
    
    usku_id = create_usku()
    brand_name = await brand_sql.Client(ctx).fetch.brand_name_by_id(brand_id)

    '''ADDING THE THE DATA IN THE DB AFTER FORMATTING IT'''
    sql_attributes_value = {
    "brand_id": brand_id,
    "usku_id": usku_id,                     
    "type_id": category_id,
    "vendor": listing_attributes.get("vendor", brand_name),          
    "brand_name": listing_attributes.get("brand_name", brand_name),
    "type_name": type_name
    }

    mongodb_attribute_value = {
        "usku_id": usku_id
    }

    #updating the values
    listing_attributes.update(sql_attributes_value)
    category_attributes.update(mongodb_attribute_value)

    try:
        sql_response, mongo_response = await asyncio.gather(mariadb.Client(ctx).insert.product(listing_attributes),
                                        mongodb.Client(ctx).insert.product(category_attributes)) # db query
        if sql_response.get("error") is not None:
            if sql_response.get('error') == 1062:
                return {"error": "Duplicate sku id", 'status': 'failed', 'message': 'SKU ID already exists'}, 409
            elif sql_response.get("error") == 1366:
                return {'status': 'failed', 'message': 'Invalid value', "error": "Incorrect value for the listing_attributes fields"}, 400
            else:
                return {'status': 'failed', 'message': 'Could not upload the product listing attributes', "error": "Invalid value for the listing_attributes column"}, 400

        if mongo_response.get('error'):
            return {"status": "successful", "message": "Product has listed but the product data could not be uploaded", 'error': mongo_response.get('error')}, 202

        return {"status": "successful", "message": "Product upload completed", "usku_id": usku_id}, 200
    except Exception as e:
        print(e)
        print_exc()
        return {"status": "failed", "error": "Error occured while uploading the product"}, 500




async def update_product(usku_id: str, listing_attributes: dict, category_attributes: dict) -> tuple[dict[str, str], int]:
    tasks = []
    if listing_attributes:
        tasks.append(mariadb.Client().update.catalog(usku_id, listing_attributes))
    if category_attributes:
        tasks.append(mongodb.Client().update.catalog(usku_id, category_attributes))

    responses = await asyncio.gather(*tasks)

    for response in responses:
        if response != "ok": 
            return {"status": "failed", "message": "error occured while updating the catalog"}, 500

    return {"status": "successful", "message": "successfully updated the catalog product"}, 200




async def delete_product(usku_id: str) -> tuple[dict[str, str], int]:
    """Deletes the product from rdbms(mariadb), nosql(mongodb) and then images from s3 server(minio)
    
    Parameters:
        usku_id:

    Returns:
        returns the `tuple()` with 
        - dict:
        - api status

    """
    images = await imagesql.Client().fetch.image(usku_id) # image object keys for s3
    db_query = await asyncio.gather(mariadb.Client().delete.catalog(usku_id),
                                    mongodb.Client().delete.catalog(usku_id)
                                    )

    if db_query[0] != "ok" or db_query[1] != "ok" or images == "error":
        return {"status": "request failed", "message": "error occured while deleting from the catalog"}, 500
    else:
        '''iterate over each image names and sepeate with their file paths acc to the image type
            and send to the image delete function from imageio
        '''
        tasks = []
        for image_details in images if images else []:
            '''we have deleted the image records from the dbms so we are calling the s3 bucket 
            rather the delete image service from the catalog.images'''
            tasks.append(asyncio.to_thread(s3.delete_object, _product_image_bucket, key=image_details.get("image_url")))
        try:
            s3_response = await asyncio.gather(*tasks)
            if "error" in s3_response:
                return {"status": "successful", "message": "could not delete the product images but they are inaccessible"}, 202
        except Exception as e:
            print(f"could not proceed to delete the images in the product delete api")
            print_exc()
            print(e)
            return {"status": "successful", "message": "image deletion scheduled"}, 202       
        
        return {"status": "successful", "message": "item deleted from the catalog"}, 200




@product_access_required
async def get_product(usku_id: str) -> tuple[dict, int]:
    '''get the uploaded catalog products and status'''
    product_data = await asyncio.gather(mariadb.Client().fetch.catalog_product(usku_id),
                                        mongodb.Client().fetch.catalog_product(usku_id))
    
    if product_data[0].get("error"):
        return {"status": "failed", "message": "request failed"}, 400
    elif product_data[1].get('error'):
        return product_data[0]| {"error": "Could not fetch product details"}, 202

    # print(product_data[1])
    product_data = product_data[0].get('value') | product_data[1].get('value')
    return product_data, 200



async def get_products(brand_id: str, status: str| None = None, 
                                category: str| None = None, 
                                rows: int = 10, page: int = 1, order: str = 'updated_at') -> tuple[dict[str, str], int]:
    """Returns the uploaded product's listing basic information
    
    Args:
        brand_id:
            Unique ID for the brand
    
    Returns:
        tuple[]:
            [0] -> dict with 
                - on success -> `catalog_list`: dict[]
                - on failure -> `status`, `message`
            
            [1] -> rest status code
    """
    try:
        values = models.CatalogListPagitation(rows=rows, page=page)
        rows = values.rows if values.rows else 10
        page =  values.page if values.page else 1
    except Exception as e:
        print(e)
        print_exc()
        return {'status': 'failed', 'message': 'Invalid page', 
                'errors': [{
                    'field': error.get('loc'), 
                    'message': error.get('msg')
                }for error in e.errors()]}, 422

    conditions = {'status': status,
                  'type_name': category,
                  'offset': rows * (page -1) if rows and page else 0,
                  'limit': rows,
                  'order': order}

    sql_response = await mariadb.Client().fetch.catalog_list(brand_id, conditions)
    if sql_response == "error":
        return {"status": "failed", "message": "could not fetch the catalog data"}, 500

    total_items = sql_response.get('page_data').get('total_items')
    total_pages = math.ceil(total_items/rows)
    pagigation = {
        'total_items': total_items,
        'current_page': page,
        'rows_per_age': rows,
        'current_rows': len(sql_response.get('catalog_data')),
        'total_pages': total_pages,
        'has_next_page': True if page < total_pages else False,
        'has_previous_page': True if page > 1 else False,
    }
    
    return {"catalog_list": sql_response.get('catalog_data'), "pagitation": pagigation}, 200
