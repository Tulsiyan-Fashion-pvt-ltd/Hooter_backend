from quart import current_app
from typing import Literal
from datetime import datetime
from asyncmy.cursors import DictCursor

class Client:
    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool
        self.insert = self.Insert(self)
        self.delete = self.Delete(self)
        self.fetch = self.Fetch(self)

    class Insert:
        def __init__(self, parent):
            self.pool = parent.pool

        async def profile_img_key(self, brand_id: str, key: str) -> dict[str, str|int]:
            """Uploads the profile image key to the db

            Args:
                - brand_id
                    Unique brand ID

                - key
                    S3 object key

            Returns:
                - on success
                    {"status": "ok"}
                - on error
                    {'status': 'failed', 'code': 'ed37ed2d', 'error': `sql error status`}
                    """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor() as cursor:
                        query = '''
                            UPDATE brand
                            SET profile_img_key = %s
                            WHERE brand_id = %s
                            '''

                        values = (key, brand_id)
                        await cursor.execute(query, values)
                        return {'status': 'ok'}
                except Exception as e:
                    print(e)
                    return {'status': 'failed', 'code': 'ed37ed2d', 'error': e.args[0]}




    class Delete:
        def __init__(self, parent):
            self.pool = parent.pool

        async def profile_img_key(self, brand_id: str) -> dict[str, str|int]:
            """Delete brand profile image key

            Args:
                - brand_id
                    Unique brand ID

            Returns:
                - on success
                    {"status": "ok"}
                - on error
                    {'status': 'failed', 'code': 'ed37ed2d', 'error': `sql error status`}
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor() as cursor:
                        query = '''
                            UPDATE brand
                            SET profile_img_key = %s
                            WHERE brand_id = %s
                            '''

                        values = (None, brand_id)
                        await cursor.execute(query, values)
                        return {'status': 'ok'}
                except Exception as e:
                    print(e)
                    return {'status': 'failed', 'code': 'ed37ed2d', 'error': e.args[0]}

    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool

        async def brand_profile(self, brand_id: str) -> dict[str, str]:
            """
            Returns brand profile which includes `profile_img_key`, `entity_name` and `brand_name`
            if data exists or `None`
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''SELECT profile_img_key, entity_name, brand_name
                            FROM brand WHERE brand_id = %s
                            '''
                        values = (brand_id, )
                        await cursor.execute(query, values)
                        brand_profile = await cursor.fetchone()
                        return brand_profile
                except Exception as e:
                    print(e)
                    return {'status': 'failed', 'error': e.args[0], 'code': 'cb02df09'}
