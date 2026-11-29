"""
WRITTER: FARHAN AHMAD
DATE: 18 OCT 2026

DESC:
    tasks.py is a host for reddis job queue. It is helpful for running background tasks into seperate thread.

NEED:
    Background tasks can be resumed if we use arq in case of a system failure or a server restart and 
    having a seperate execution for background heavy jobs will ease up for the event loop to run more efficiently.

USAGE:
    Whichever background function you want to run. 
        1. Register it here in the functions list inside `WorkSettings` class
        2. enqueue the job using this syntax:
            job = await current_app.arq.enqueue_job(
                "registered_func_name",
                "arguments_to_pass",
                "second_arg_to_pass",
            )

            job_id = job.job_id         #job id
"""


from arq.connections import RedisSettings
from arq import create_pool
import os
from dotenv import load_dotenv
import asyncmy
import asyncio
from pymongo import AsyncMongoClient

load_dotenv()

REDIS_SETTINGS = RedisSettings(
        host=os.environ.get('HOOTER_REDIS_HOST'),
        port=int(os.environ.get('HOOTER_REDIS_PORT')),
        password=os.environ.get('HOOTER_REDIS_PASSWORD')
    )


async def startup(ctx):
    '''setting up sql connection pool'''
    connection = False
    count = 0
    while connection == False and count <= 20:
        try:
            ctx['pool'] = await asyncmy.create_pool(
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

    '''setting up mongodb client'''
    try:
        print('testing')
        ctx["mongo"] = AsyncMongoClient(
            host=os.environ["MONGO_HOST"],
            port=int(os.environ["MONGO_PORT"]),
            username=os.environ["MONGO_USER"],
            password=os.environ["MONGO_PASSWORD"],
            authSource="admin",
        )
    except Exception as e:
        print(e)
        raise Exception('Mongo db connection failed')

    '''setting redis client'''
    ctx['redis'] = await create_pool(REDIS_SETTINGS)



async def shutdown(ctx):
    ctx['pool'].close()
    await ctx['pool'].wait_closed()
    ctx['mongo'].close()




# functions
from catalog.products.tasks import upload_xlsx


async def test(ctx):
    print("route", f"mongodb://{os.environ.get('MONGO_USER')}:{os.environ.get('MONGO_PASSWORD')}@{os.environ.get('MONGO_HOST')}:{os.environ.get('MONGO_PORT')}/{os.environ.get('MONGO_DB')}?authSource=admin")
    return ctx['mongo']

class WorkerSettings:
    functions = [upload_xlsx, test]
    redis_settings = REDIS_SETTINGS
    on_startup = startup
    on_shutdown = shutdown


if __name__ == "__main__":
    print(os.environ.get('HOOTER_REDIS_PORT'))