from quart import Blueprint
from utils.prerequirements import login_required, brand_required

shopify_images = Blueprint('shopify_images', __name__, url_prefix='/images')



@shopify_images
@login_required
@brand_required
async def upload_image():
    return 'ok'