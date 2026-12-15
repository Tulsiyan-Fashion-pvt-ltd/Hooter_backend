from quart import current_app
from asyncmy.cursors import DictCursor
from datetime import datetime
from catalog.products.authorize import product_access_required

class Client:
    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool
        self.insert = self.Insert(self)
        self.fetch = self.Fetch(self)

    class Insert:
        def __init__(self, parent):
            self.pool = parent.pool

        async def grn(self, data: dict):
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor() as cursor:
                        query = '''
                                    insert into grn(inward_id, created_at)
                                    values(%s, %s)
                                '''
                        values = (data.get("inward_id"), datetime.now())

                        await cursor.execute(query, values)
                        return "ok"
                except Exception as e:
                    print(f"error enountered while adding grn record\n{e}")
                    return "error"

    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool

        async def grn_count(self, inward_id):
            """
            FETCHES THE NUMBER OF GRNS FOR THE PROVIDED INWARD ID
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''
                                select count(grn_id) as count from grn where inward_id = %s
                                '''
                        values = (inward_id, )
                        count = await cursor.execute(query, values)
                        return count.get("count") if count else "error"
                except Exception as e:
                    print(f"error occured while fetching the grn count for the inward {inward_id}\n{e}")
                    return {"error", e.args[0]}
