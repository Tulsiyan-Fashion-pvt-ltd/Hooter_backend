import asyncio
from io import BytesIO
from catalog.categories import mongodb as categorie_ssql
from utils import helper, workbook
from time import time
from traceback import print_exc
from catalog.products.services import create_product
from catalog.categories.services import get_product_attributes
from . import models
from pydantic import ValidationError
import json
from .helper import store_temp_error_excel_sheet
from os import getenv
from dotenv import load_dotenv
load_dotenv()


async def upload_xlsx(ctx, xlsx_data: bytes, category_id: str, brand_id: str) -> dict[str, str|int|BytesIO]:
    """Upload bulk products to the server and create a new xlsx sheet if the upload has any error in it.
    It checks the product payload if it the mendatory fields are provided and then lists the product on sql and 
    runs a fire-and-forget function to upload product data on mongodb
    
    Parameters:
        ctx:
            Application context
        xlsx_data:
            upload sheet's BytesIO object so the references outlives the request
        category_id:
            category id from product categories taxonomy
        brand_id:
            Brand ID
    
    Returns:
        dict:
            on successful upload:
            - `"status" : "successful"` 
            - `"message": str` 

            on partial uploads:
            - `"sheet": BytesIO(xlsx sheet)`
    """
    try:
        '''CHECKING ANY CORRUPTION IN HEADER VALUES'''
        all_listing_attributes, listing_mandatory_keys, category_mandatory_keys, product_attribute_schema = await asyncio.gather(categorie_ssql.Client().fetch.Attributes.Catalog(category_id, ctx).all(),
                                                                                                categorie_ssql.Client().fetch.Attributes.Catalog(category_id, ctx).mandatory(),
                                                                                                categorie_ssql.Client().fetch.Attributes.Category(category_id, ctx).mandatory(),
                                                                                                get_product_attributes(category_id, ctx=ctx))
        product_mandatory_attributes  = listing_mandatory_keys + category_mandatory_keys
        product_listing_schema = product_attribute_schema[0].get('listing_attributes')
        product_category_schema = product_attribute_schema[0].get('category_attributes')
    
        '''HEADER VERIFICATION'''
        xlsx_sheet = BytesIO(xlsx_data)
        document_header = await asyncio.to_thread(workbook.read_row, xlsx_sheet, row=1) # it's putting the pointer after the first row

        if not set(product_mandatory_attributes).issubset(set(document_header)): # if mandatory keys exists
            return {"status": "failed", "message": "redownload the bulk upload file and re-upload"}

        fields = await asyncio.to_thread(workbook.read_row, xlsx_sheet, row=1)
        names = await asyncio.to_thread(workbook.read_row, xlsx_sheet, row=2)

        '''values needs to be used multiple times so creating it outside the block and constructing once'''
        fields, names = [], []

        error_sheet = None # Storing eror sheet
        total_products = (await asyncio.to_thread(workbook.ttl_rows, xlsx_sheet)) - 2 #For progress report work_done/ttl_work, not counting header and name
        uploaded_products = 0
        init_time = time()

        '''publishing repo'''
        payload = {"status": "pending", "progress": "0%", "time": init_time}
        await ctx['redis'].publish(f"job:{ctx['job_id']}", json.dumps(payload))
        
        '''Iterating over sheet rows'''
        for attributes in await asyncio.to_thread(workbook.read_generator, BytesIO(xlsx_data)): # creating the fresh sheet to void any pointer conflicts
            '''VALIDATING PRODUCT ATTRIBUTES'''
            values = [] # getting the values of each products
            listing_attributes, category_attributes = {}, {}

            #creating sql and mongodb attribute objects list out of attributes collection of attribute object
            for attribute in attributes:
                fields.append(attribute.get("field")) if len(fields) <= len(attributes) else None #logic if the len of fields is equal to lens of attributes which means any next append is duplicate
                names.append(attribute.get("name")) if len(names) <= len(attributes) else None
                values.append(attribute.get("value")) # values is defined inside the loop so it's getting cleared

                '''POPULATING LISTING AND CATEGORY ATTRIBUTES FOR PRODUCT CREATION'''
                if attribute.get("field") in all_listing_attributes:
                    listing_attributes[attribute.get("field")] = attribute.get("value") 
                else:
                    category_attributes[attribute.get("field")] = attribute.get("value") 

            '''PRODUCT ATTRIBUTES VALIDATION CHECK'''
            try:
                ProductDetailsModel = models.buildProductAttributeModel(product_category_schema)
                ListingAttributesModel = models.buildProductAttributeModel(product_listing_schema)

                listing_attributes = ListingAttributesModel.model_validate(listing_attributes).model_dump()
                category_attributes = ProductDetailsModel.model_validate(category_attributes).model_dump()
            except ValidationError as e:
                try:
                    if error_sheet is None:
                        error_sheet = await asyncio.to_thread(workbook.create, fields=['error']+ fields, names=["Error"]+names)

                    error_sheet = await asyncio.to_thread(workbook.write, error_sheet, row=[f"Field: {error.get('loc')}, Error: {error.get('msg')} " for error in e.errors(include_context=False)]+values)
 
                except Exception as e:
                    print(e)
                    print_exc()
                    await publisher_exit(ctx)
                    return {"status": "failed", "message": "unable to create error sheet", 'error': str(e)}

            else:
                '''UPLOAD THE DATA'''
                try:
                    response = await create_product(brand_id, listing_attributes, category_attributes, category_id, ctx=ctx)
                    '''Counting progress for background job'''
                    uploaded_products += 1

                    payload['progress'] = f"{round((uploaded_products/total_products)*100, 2)}%"
                    payload['time'] = time() - init_time
                    await ctx['redis'].publish(f"job:{ctx['job_id']}", json.dumps(payload))

                    if response[1] >= 400:
                        if error_sheet is None:
                            error_sheet = await asyncio.to_thread(workbook.create, fields=['error']+ fields, names=["Error"]+names)

                        error_sheet = await asyncio.to_thread(workbook.write, error_sheet, row=[response[0].get('error')]+values)
                except Exception as e:
                    print(e)
                    print_exc()
                    await publisher_exit(ctx)
                    result = {"status": "failed", "message": "Unable to upload product or create error sheet", 'error': str(e)}
                    return result

        await publisher_exit(ctx) 
        if not error_sheet:
            result = {"status": "successful", "message": "Products uploaded", 'error_sheet': None}
            return result
        else: 
            error_sheet = await asyncio.to_thread(workbook.write, error_sheet, row=["Remove the error column entirely before uploading this file after correction"])
            # file_path = await store_temp_error_excel_sheet(error_sheet)
            result = {"status": "successful", "message": "Products uploaded", 'download_link': getenv('APP_DOMAIN')+f'/catalog/products/error_sheet/{ctx['job_id']}'}
            '''Store error sheet in redis'''
            await ctx['redis'].set(f"error_excel_sheet:{ctx['job_id']}", error_sheet.getbuffer(), ex=86400)
            return result
    except Exception as e:
        print(e)
        print_exc()
        await publisher_exit(ctx)
        result = {'status': 'failed', "message": "Could finish uploading products", 'error': str(e)}
        return result



async def publisher_exit(ctx):
    """Send the exit message for the listener"""
    await ctx['redis'].publish(f"job:{ctx['job_id']}", "exit")
    return None