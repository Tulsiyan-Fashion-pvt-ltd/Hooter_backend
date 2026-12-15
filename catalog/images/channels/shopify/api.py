from quart import Blueprint
from utils.prerequirements import login_required, brand_required
from . import services
from catalog.products.authorize import product_api_access_required
from integrations.sales_channels.shopify.authorize import active_shopify_store_api_access_required
from security_extensions import validate_csrf

# blueprint will pass the store_id kwarg
shopify_images = Blueprint('shopify_images', __name__, url_prefix='/shopify/<store_id>')





@shopify_images.put('/<usku_id>')
@validate_csrf
@login_required
@brand_required
@product_api_access_required
@active_shopify_store_api_access_required
async def upload_image(store_id, usku_id: str):
    print('working', flush=True)
    await services.upload_product_image(usku_id, store_id)
    return 'ok'