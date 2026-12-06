from quart import Blueprint
from .shopify.api import shopify_products




product_channels = Blueprint("product_channels", __name__, url_prefix = '/channels')
product_channels.register_blueprint(shopify_products)