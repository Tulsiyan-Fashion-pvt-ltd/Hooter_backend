from ... import mariadb as images_sql
from catalog.products.authorize import product_access_required
from . import helper



async def upload_product_image(usku_id:str, store_id:int):
    '''Upload product image to shopify product variant'''
    images_sql_client = images_sql.Client()

    images = await images_sql_client.fetch.image(usku_id, variation='original')
    print(images)
    
    await helper.upload_images(store_id, images=images)
    return "ok"