from quart import current_app



class Client:
    def __init__(self, ctx:dict|None=None):
        self.pool = ctx['pool'] if ctx is not None else current_app.pool
        self.insert = self.Insert(self)
        self.fetch = self.Fetch(self)


    class Insert:
        def __init__(self, parent):
            self.pool = parent.pool


        async def variant(self, variant_obj: dict[str, str|int]) -> None:
            '''create shopify product variant record

            Args:
                varaint_obj(dict):
                    keys -> `variant_id`, `usku_id`, `product_id`
            '''
            async with self.pool.acquire() as connection:
                async with connection.cursor() as cursor:
                    query = '''INSERT INTO
                                    shopify_product_variants(
                                        variant_id, usku_id, product_id
                                    )
                                VALUES(%s, %s, %s)
                            '''
                    values = (variant_obj.get('variant_id'),
                              variant_obj.get('usku_id'),
                              variant_obj.get('product_id')
                              )
                    await cursor.execute(query, values)


        async def variants(self, variants_obj: list[dict[str, str|int]]) -> None:
            '''create shopify product variant records

            Args:
                varaint_obj(dict):
                    keys -> `variant_id`, `usku_id`, `product_id`
            '''
            async with self.pool.acquire() as connection:
                async with connection.cursor() as cursor:
                    query = '''INSERT INTO
                                    shopify_product_variants(
                                        variant_id, usku_id, product_id
                                    )
                                VALUES(%s, %s, %s)
                            '''
                    values = [
                                (
                                    variant_obj.get('variant_id'),
                                    variant_obj.get('usku_id'),
                                    variant_obj.get('product_id')
                                )
                                for variant_obj in variants_obj
                              ]
                    await cursor.executemany(query, values)


    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool


        async def variant_id(usku_id:str, shopify_product_id:int):
            ...
