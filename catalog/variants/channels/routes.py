from quart import Blueprint
from .shopify.api import shopify_variants




variant_channels = Blueprint("variants_channels", __name__, url_prefix = '/channels')
variant_channels.register_blueprint(shopify_variants)