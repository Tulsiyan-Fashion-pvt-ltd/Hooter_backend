from catalog.products import services as product_services, mariadb as product_sql, mongodb as product_mongo
from . import helper
import asyncio
from . import mariadb


async def upload_product(store_id: str, usku_id: str):
    listing, type_id, category = await asyncio.gather(product_sql.Fetch().catalog_product(usku_id), 
                                            product_sql.Fetch().product_category_id(usku_id),
                                            product_mongo.Fetch().catalog_product(usku_id))

    if 'ok' not in [type_id.get('status'), listing.get('status'), category.get('status')]:
        raise Exception({'status': 'failed', 'message': 'Failed to fetch product type ID', 'error': type_id.get('error')})

    listing, type_id, category = listing.get('value'), type_id.get('value'), category.get('value')
    shopify_product_gid = await helper.create_product(store_id, type_id, listing, category)

    if type(shopify_product_gid) == str:
        shopify_product_gid_split = shopify_product_gid.split('/')
        shopify_product_id= shopify_product_gid_split[len(shopify_product_gid_split)-1]
        synced_product = {
            "shopify_product_id": shopify_product_id,
            "store_id": store_id,
            "usku_id": usku_id
        }
        await mariadb.Write().shopify_listing(synced_product)
        return shopify_product_gid

    raise Exception({'status': 'failed', 'message': 'Shopify product upload service failed', 'code': 'f8535e5b'})