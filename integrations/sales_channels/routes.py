from quart import Blueprint
from .shopify.routes import shopify
from .amazon.routes import amazon
from .flipkart.routes import flipkart



channels = Blueprint("channels", __name__, url_prefix = "/channels")

channels.register_blueprint(shopify)
channels.register_blueprint(amazon)
channels.register_blueprint(flipkart)