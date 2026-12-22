from quart import Blueprint
from utils.prerequirements import login_required, brand_required
from integrations.sales_channels.shopify.authorize import active_shopify_store_api_access_required
from catalog.products.authorize import product_api_access_required
from security_extensions import validate_csrf
from . import services
from traceback import print_exc


shopify_products = Blueprint("shopify_products", __name__, url_prefix="/shopify/<store_id>")



@shopify_products.put('/<usku_id>')
@validate_csrf
@login_required
@brand_required
@active_shopify_store_api_access_required
@product_api_access_required
async def upload_product(store_id: str, usku_id: str):
    try:
        product_id = await services.upload_product(store_id, usku_id)
        return {'status': 'successful', 'message': 'Product uploaded in shopify', 'shopify_product_id': product_id}, 200
    except Exception as e:
        print_exc()
        return {'status': 'failed', 'error': e.args[0], 'message': 'Product upload failed', 'code': 'fdab7c28'}, 500