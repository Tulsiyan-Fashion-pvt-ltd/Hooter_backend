from quart import Blueprint
from .shopify.api import shopify_images

images_channels = Blueprint("images_channels", __name__, url_prefix = '/channels')



images_channels.register_blueprint(shopify_images)
