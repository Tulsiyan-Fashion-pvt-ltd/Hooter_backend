from quart import current_app
from catalog.categories import mongodb
import asyncio
from async_lru import alru_cache
from functools import wraps
from utils import workbook



@alru_cache(maxsize=128, ttl=900)
async def top_level_categories():
    categories = await mongodb.Fetch().top_level_categories()
    if categories.get('status') != 'ok':
        return {'status': 'failed', 'message': 'Could not fetch top level product categories', 'code': 'a70940b8'}, 500

    return {'level0': categories.get('value')}, 200


@alru_cache(maxsize=128, ttl=900)
async def next_level_categories(id: str) -> list:
    categories = await mongodb.Fetch().next_level_categories(id)
    if categories.get('status') != 'ok':
        return {'status': 'failed', 
                'message': 'Could not fetch next level product categories', 
                'code': '885f9596', 
                'error': categories.get('error')
                }, 500

    return {'next': categories.get('value')}, 200



@alru_cache(maxsize=128, ttl=900)
async def get_product_attributes(category_id: str, vertical: int| None = None, ctx: dict| None = None):
    """Get the object of product attributes including `listing_attributes`, `category_attributes`
    and `image_attributes`. 

    Parameters:
        - category_id (str) -> taxonomy category id
        - vertical (int) -> level0 vertical index number
        - ctx (dict) optional -> context for the application
    Returns:
        On success:
            - tuple[dict[str, list], int]
                index 0 -> dict contaning the attributes
                index 1 -> rest api status
        On failure:
            - tuple[dict[str, str], int]
                index 0 -> dict containing `"status"` and `"message"`
                index 1 -> rest api status
    """
    product_attributes = await asyncio.gather(mongodb.Fetch(ctx).listing_schema(), mongodb.Fetch(ctx).category_schema(category_id),
                   mongodb.Fetch(ctx).image_schema(category_id))
    
    # print(product_attributes)
    catalog_schema = product_attributes[0]
    category_schema = product_attributes[1]
    image_attributes = product_attributes[2]

    if catalog_schema.get('error') is not None:
        return {"status": "interrupted", "message": "attributes are not available for this product"}, 500


    # if category_schema.get("attributes") == None and vertical == None:
    #     return {'status': 'failed', 'message': 'Vertical is required for this product'}, 400
    
    # category_attributes = category_schema.get("attributes")  if category_schema.get("attributes") != None else []

    # if category_attributes[0] == "error":
    #     return {"status": "failed", "message": "invalid vertical for the category id"}, 400
    
    return {
        "listing_attributes": catalog_schema.get("attributes"),
        "category_attributes": category_schema.get("attributes"),
        "image_attributes": image_attributes.get("attributes")
    }, 200



# @alru_cache(maxsize=128, ttl=900)
async def get_product_bulkupload_workbook(category_id, ctx: dict| None = None):
    """Get product bulk upload workbook for the desired category.
    
    Parameters:
        - category_id (str) -> category id from the category taxonomy api
        - vertical (int) -> vertical index from the top level taxonomy api

    Returns:
        On success:
            - xlsx workbook (bytes)
            - tuple[dict[str, str], int]
                index 0 -> dict containing `status` and `message`
                index 1 -> rest api status
    """
    attributes = await asyncio.gather(mongodb.Fetch(ctx).listing_schema(), 
                                          mongodb.Fetch(ctx).category_schema(category_id))


    attributes = attributes[0].get("attributes") + attributes[1].get('attributes')

    new_workbook = await asyncio.to_thread(workbook.create, attributes)
    return new_workbook