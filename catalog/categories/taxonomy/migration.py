from pymongo import AsyncMongoClient
import aiofiles
import json
from os import getenv
from dotenv import load_dotenv
import asyncio
from types import SimpleNamespace
load_dotenv()


async def migrate_shopify_taxonomy_to_mongodb():
    '''Read the shopify taxonomy file and migrate it to the mongodb'''
    print("Started migration")

    print("Connecting Mongodb")
    mongo = AsyncMongoClient(getenv('MONGO_URI'))
    mongo = SimpleNamespace(client=mongo, db=mongo.get_default_database())
    print("Mongodb connected")
    
    print("Opening shopify_taxonomy.json")
    async with aiofiles.open('./product_category_taxonomy/shopify_taxonomy.json', mode='r') as f:
        contents = await f.read()
        taxonomy = json.loads(contents)
        taxonomy = taxonomy.get('verticals')


    # await mongo.db.top_level_product_categories.create_index({'id': 1}, {'unique': True})

    print("Writting  categories to product_categories collection")
    '''create top level category list'''
    for vertical in taxonomy:  # categorising category properties

        for category in vertical['categories']:
            category_payload = {
                    "name": category.get("name"),
                    "full_name": category.get("full_name"),
                    "id": category.get("id"),
                    "level":  category.get("level"),
                    "parent_id":  category.get("parent_id"),
                    "children": category.get('children')
                }

            try:
                await mongo.db.product_categories.insert_one(category_payload)

                if len(category.get('children')) == 0 and len(category.get('attributes')) != 0:
                    attribute_schema = {
                        "type_id": category.get('id'),
                        "name": category.get('name'),
                        'attributes': [{
                            "name": attribute.get('name'),
                            "handle": attribute.get('handle'),
                            "field": attribute.get('handle').replace('-','_'),
                            "description": attribute.get('description'),
                            "required": attribute.get('required')
                        }for attribute in category.get('attributes')]
                    }
                    await mongo.db.product_attribute_schema.insert_one(attribute_schema)
            except Exception as e:
                print(e)
    print("Categories uploaded")

    mongo.db.product_attribute_schema.createIndex({'type_id': 1}, {'unique': True})
    mongo.db.product_categories.createIndex({'id': 1}, {'unique': True})
    await mongo.close()

if __name__ == "__main__":
    asyncio.run(migrate_shopify_taxonomy_to_mongodb())