from quart import current_app
from traceback import print_exc
from typing import Literal

class Client:
    def __init__(self, ctx: dict | None = None):
        self.mongo = ctx["mongo"] if ctx is not None else current_app.mongo
        self.insert = self.Insert(self)
        self.fetch = self.Fetch(self)

    class Insert:
        def __init__(self, parent):
            self.mongo = parent.mongo

        async def category_schema(self, id: str, name: str, attributes: dict) -> dict:
            """WRITES THE CATETGORY SCHEMA INTO THE MONGODB\n
            It used when the category schema is not available and need to search from taxonomy file.
            After reading from the file the data gets stored in the db.
            """
            try:
                doc = await self.mongo.db.product_attribute_schema.insert_one({"type_id": id, "name": name, "attributes": attributes})
                return {"error": None, "status": "ok"}
            except Exception as e:
                print(f"error encountered while writing the category attributes\n{e}")
                return {"error": str(e), "status": "failed"}

    class Fetch:
        def __init__(self, parent):
            self.mongo = parent.mongo

        async def category_name(self, type_id: str) -> dict[Literal['name'], str]:
            '''Checks if a type_id exists in the category schema or not
            Arguments:
                type_id:
                    category id from shopify taxonomy

            Returns:
                On failure:
                    dict[str, str]:
                        "error": "invalid type id"

                On success:
                    dict[str, str]:
                        "name": `str`
            '''
            try:
                doc = await self.mongo.db.product_attribute_schema.find_one({"type_id": type_id}, {"_id": 1, "name": 1})
                return {"error": "invalid type id"} if not doc else doc
            except Exception as e:
                print(e)
                print_exc()
                return "error"


        async def category_schema(self, type_id: str) -> dict:
            """
            SCHEMA IMPORTANT FOR PRODUCT CATEGORY SPECIFIC\n
            Returns {"attributes": []}
            """
            try:
                    doc = await self.mongo.db.product_attribute_schema.find_one({"type_id": type_id}, {"_id": 0, "type_id": 0})

                    if not doc:
                        return {"error": "Not found"}
                    return doc
            except Exception as e:
                    print(e)
                    return {"error": str(e)}


        async def listing_schema(self):
            """
            SCHEMA IMPORTANT FOR LISTING\n
            Returns {"attributes": []}
            """
            try:
                  doc = await self.mongo.db.universal_catalog_schema.find_one({}, {"_id": 0})
                  if not doc:
                      return {"error": "Not found"}

                  return doc
            except Exception as e:
                  print(e)
                  return {"error": str(e)}


        # fetching the image schema from the sql based upon the product type id
        async def image_schema(self, type_id: str):
            """
            SCHEMA FOR IMAGE\n
            Returns {"attributes": []}
            """
            try:
                doc = await self.mongo.db.image_schema.find_one({"type_id": type_id}, {"_id": 0, "type_id": 0})
                if not doc:
                    doc = await self.image_schema("default")
                if not doc:
                    return {"error": "Not found"}

                return doc
            except Exception as e:
                print(e)
                return {"error": str(e)}


        async def top_level_categories(self) -> dict[Literal['status', 'value', 'error'], any]:
            '''Returns list of top level category objects in value'''
            try:
                doc = self.mongo.db.product_categories.find({'level': 0}, {"_id": 0, "children": 0, "level": 0})
                doc = await doc.to_list()
                return {'status': 'ok', 'value': doc if doc else []}
            except Exception as e:
                return {'status': 'failed', 'error': str(e)}


        async def next_level_categories(self, id) -> dict[Literal['status', 'value', 'error'], any]:
            '''Returns list of children category dict for the given type_id'''
            try:
                doc = await self.mongo.db.product_categories.find_one({'id': id}, {"_id": 0, "children": 1})

                print(doc)
                return {'status': 'ok', 'value': doc.get('children') if doc else []}
            except Exception as e:
                return {'status': 'failed', 'error': str(e)}




        # fetch all the attributes of the product or stock
        class Attributes():
            """
            LISTS OF ATTRIBUTES
            """

            class Category():
                """
                Listing specific attributes
                """
                def __init__(self, type_id: str, ctx: dict | None = None):
                    self.type_id = type_id
                    self.mongo = ctx['mongo'] if ctx is not None else current_app.mongo
                    self.ctx = ctx


                # fetch only mandatory schema keys of any niche
                async def mandatory(self):
                    doc = await Client(self.ctx).fetch.category_schema(self.type_id)
                    if not doc:
                      return None

                    attributes = doc.get("attributes")
                    category_mandatory_keys = [attribute.get("field") for attribute in attributes if attribute.get("required") == True] if attributes else []
                    return category_mandatory_keys


                # to fetch all the attribute schema any niche id
                #there is no point of checking all the fields since category fields an be many there is no way to cross check what data fields are getting stored
                async def all(self):
                    doc = await Client(self.ctx).fetch.category_schema(self.type_id)
                    if not doc:
                      return None

                    attributes = doc.get("attributes")
                    category_keys = [attribute.get("field") for attribute in attributes if attributes] if attributes else []
                    return category_keys


            class Catalog():
                """
                Catalog specific attribute
                """
                def __init__(self, type_id: str, ctx: dict | None = None):
                    self.type_id = type_id
                    self.mongo = ctx['mongo'] if ctx is not None else current_app.mongo
                    self.ctx = ctx


                async def mandatory(self):
                    """fetch only mandatory attribute keys for catalog listing"""
                    doc = await Client(self.ctx).fetch.listing_schema()
                    if not doc:
                      return None

                    attributes = doc.get("attributes")
                    universal_mandatory_keys = [attribute.get("field") for attribute in attributes if attribute.get("required") == True]
                    return universal_mandatory_keys


                async def all(self):
                    """to fetch all the attribute schema for catalog listing"""
                    doc = await Client(self.ctx).fetch.listing_schema()
                    if not doc:
                      return None

                    attributes = doc.get("attributes")
                    universal_mandatory_keys = [attribute.get("field") for attribute in attributes]
                    return universal_mandatory_keys


            class Images():
                """
                Image specific attribute
                """
                def __init__(self, type_id: str, ctx: dict | None = None):
                    self.type_id = type_id
                    self.mongo = ctx['mongo'] if ctx is not None else current_app.mongo
                    self.ctx = ctx


                async def mandatory(self):
                    """fetch only mandatory attribute keys for images"""
                    doc = await Client(self.ctx).fetch.image_schema(self.type_id)


                    if doc.get('error'):
                       doc = await Client(self.ctx).fetch.image_schema("default")

                    attributes = doc.get("attributes")

                    image_mandatory_keys = [attribute.get("field") for attribute in attributes if attribute.get("required") == True]
                    return image_mandatory_keys


                # we don't need to check for all images. only mandatory images
                # async def all(self, ctx=None):
                #     """to fetch all the attribute schema for images"""
                #     doc = await Fetch(ctx).image_schema(self.type_id)
                #     if not doc:
                #       return None

                #     attributes = doc.get("attributes")
                #     all_image_keys = [attribute.get("field") for attribute in attributes]
                #     return all_image_keys
