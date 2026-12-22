from quart import Quart
from quart_cors import cors
from pages import page # importing the page blueprint for the page routes
import os
from inventory.routes import inventory 
from catalog.routes import catalog  
from brand.routes import brand
from users.routes import users
from integrations.api import integrations_api
from dotenv import load_dotenv
import asyncmy
from datetime import timedelta
from pymongo import AsyncMongoClient
import asyncio
from swagger_ui import api_doc
from security_extensions import limiter, security
from arq.connections import RedisSettings
from arq import create_pool
from types import SimpleNamespace
from redis.asyncio import Redis
import boto3
from botocore.config import Config


load_dotenv()  # Load environment variables from .env file

app = Quart(__name__)


app = cors(
    app, 
    allow_credentials=True,
    allow_origin=os.getenv("ALLOWED_ORIGINS").split(','),
    max_age=timedelta(days=1))

'''Rate Limiter'''
limiter.init_app(app)

'''Session and cookies config'''
app.secret_key = os.environ.get('HOOTER_SECRET_KEY')
app.config["SECRET_KEY"] = os.environ.get('HOOTER_SECRET_KEY')
app.config["SESSION_COOKIE_SAMESITE"] = "None"
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=1)
# app.config["SESSION_COOKIE_SECURE"] = bool(os.environ.get('SESSION_COOKIE_SECURE'))  # because you're using http locally
app.config["SESSION_COOKIE_SECURE"] = True
app.config["SESSION_COOKIE_HTTPONLY"] = True


'''SQL DB config'''
app.config['MYSQL_HOST'] = os.environ.get('HOOTER_DB_HOST')
app.config['MYSQL_PORT'] = int(os.environ.get('HOOTER_DB_PORT'))
app.config['MYSQL_USER'] = os.environ.get('HOOTER_DB_USER')
app.config['MYSQL_PASSWORD'] = os.environ.get('HOOTER_DB_PASSWORD')
app.config['MYSQL_DB'] = os.environ.get('HOOTER_DB')
app.config['MYSQL_PORT'] = int(os.environ.get('HOOTER_DB_PORT', '3306'))


'''Registering blueprints'''
app.register_blueprint(security)
app.register_blueprint(page)
app.register_blueprint(brand)
app.register_blueprint(catalog)
app.register_blueprint(inventory)
app.register_blueprint(users)
app.register_blueprint(integrations_api)


# creating and closing of the connection pool
@app.before_serving
async def sql_connection_startup():
    connection = False
    count = 0
    while connection == False and count <= 20:
        try:
            app.pool= await asyncmy.create_pool(
                host = os.environ.get('HOOTER_DB_HOST'),
                port = int(os.environ.get('HOOTER_DB_PORT')),
                user = os.environ.get('HOOTER_DB_USER'),
                password = os.environ.get('HOOTER_DB_PASSWORD'),
                db = os.environ.get('HOOTER_DB'),
                minsize = 1,
                maxsize = 20,
                autocommit=True,
                pool_recycle=28800
            )
            connection = True
        except Exception as e:
            connection = False
            count += 1
            print(e)
            await asyncio.sleep(2)

    app.arq = await create_pool(
        RedisSettings(host=os.environ.get('HOOTER_REDIS_HOST'), 
                      port=os.environ.get('HOOTER_REDIS_PORT'), 
                      password=os.environ.get('HOOTER_REDIS_PASSWORD'))
    )
    app.redis = Redis(host=os.environ.get('HOOTER_REDIS_HOST'), 
                      port=os.environ.get('HOOTER_REDIS_PORT'), 
                      password=os.environ.get('HOOTER_REDIS_PASSWORD'),
                      decode_responses=True)

    mongo_client = AsyncMongoClient(os.environ.get('MONGO_ROUTE'))
    app.mongo = SimpleNamespace(client=mongo_client, db=mongo_client.get_default_database(), close=mongo_client.close)
    app.s3 = boto3.client(
        "s3",
        endpoint_url=os.environ.get("HOOTERS3_ENDPOINT_URL"),  # MinIO
        aws_access_key_id=os.environ.get("HOOTERS3_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("HOOTERS3_SECRET_ACCESS_KEY"),
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={
                "addressing_style": "path"
            }
        )
    )

    app.ctx = {
        "pool": app.pool,
        "arq": app.arq,
        "redis": app.redis,
        "mongo": app.mongo,
        "s3": app.s3
    }
    


@app.after_serving
async def sql_connection_shutdown():
    app.pool.close()
    await app.pool.wait_closed()
    await app.arq.aclose()
    await app.redis.aclose()
    await app.mongo.close()
    await app.s3.close()




if __name__ == "__main__":
    """OPENAPI DOCS"""
    api_doc(
        app,
        config_path="./resource/openapi.yaml",
        url_prefix="/docs",
        title="Hooter internal APIs",
        editor=True
    )
    
    app.run(debug=True, host='0.0.0.0', port=os.getenv('HOOTER_APPLICATION_PORT'))
