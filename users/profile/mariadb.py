from quart import current_app
from asyncmy.cursors import DictCursor


class Client:
    def __init__(self, ctx: dict|None = None):
        self.pool = ctx['pool'] if ctx is not None else current_app.pool
        self.fetch = self.Fetch(self)



    class Fetch:
        def __init__(self, _parent: Client):
            self.pool = _parent.pool


        async def user_details(self, userid):
            async with self.pool.acquire() as conn:
                async with conn.cursor(DictCursor) as cursor:
                    try:
                        await cursor.execute(
                            '''
                            SELECT user_name,
                                   phone_number,
                                   user_email,
                                   user_designation
                            FROM user_creds
                            WHERE user_id=%s
                            ''',
                            (userid,)
                        )
                        user_data = await cursor.fetchone()
                        return user_data
                    except Exception as e:
                        print(f'encountered error while fetching user credentials\n{e}')
                        return None
