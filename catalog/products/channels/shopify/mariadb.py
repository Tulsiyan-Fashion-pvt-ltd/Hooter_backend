from quart import current_app
from asyncmy.cursors import DictCursor
from typing import Literal




class Write:
    def __init__(self, ctx: dict|None = None):
        self.pool = ctx['pool'] if ctx is not None else current_app.pool

    async def shopify_listing(self, product:dict[Literal['shopify_product_id', 'store_id', 'usku_id'], str|any]):
        """Add product sync record
        
        Args:
            :product(dict): 
                - shopify_product_id
                - usku_id
                - store_id
        """
        async with self.pool.acquire() as connection:
            try:
                async with connection.cursor(cursor=DictCursor) as cursor:
                    query = '''
                            INSERT INTO shopify_listing(
                                product_id, 
                                usku_id,
                                store_id
                            )
                            VALUES(%s, %s, %s);
                            '''
                    values= (product['shopify_product_id'], product['usku_id'], product['store_id'])
                    await cursor.execute(query, values)
            except Exception as e:
                print('Error occured while adding synced product info', str(e))
                raise Exception(e.args[0])



class Fetch:
    def __init__(self, ctx: dict|None = None):
        self.pool = ctx['pool'] if ctx is not None else current_app.pool