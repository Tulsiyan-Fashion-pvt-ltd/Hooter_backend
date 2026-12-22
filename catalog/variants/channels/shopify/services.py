from catalog.products import services as product_services, mariadb as product_sql, mongodb as product_mongo
from catalog.variants.channels.shopify import mariadb as shopify_variants_sql
from . import helper
import asyncio
from . import mariadb

async def upload_product(store_id: str, usku_id: str):
    sql = mariadb.Client()
    shopify_variants_sql_client = shopify_variants_sql.Client()
    listing, type_id, category = await asyncio.gather(product_sql.Client().fetch.catalog_product(usku_id),
                                            product_sql.Client().fetch.product_category_id(usku_id),
                                            product_mongo.Client().fetch.catalog_product(usku_id))

    if 'ok' not in [type_id.get('status'), listing.get('status'), category.get('status')]:
        raise Exception({'status': 'failed', 'message': 'Failed to fetch product type ID', 'error': type_id.get('error')})

    listing, type_id, category = listing.get('value'), type_id.get('value'), category.get('value')
    shopify_product = await helper.create_product(store_id, type_id, listing, category)

    if type(shopify_product) == dict:
        synced_product = {
            "product_id": shopify_product.get('product_id'),
            "store_id": store_id,
            "usku_id": usku_id,
            "variant_id": shopify_product.get('variant_id')
        }
        await sql.insert.shopify_listing(synced_product)
        await shopify_variants_sql_client.insert.variant(synced_product)
        return shopify_product.get('product_id')

    raise Exception('Shopify product upload service failed')