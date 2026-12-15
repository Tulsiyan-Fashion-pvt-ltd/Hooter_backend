from quart import current_app
from datetime import datetime
from asyncmy.cursors import DictCursor
from traceback import print_exc
from utils.lookup_hash import create_hash

class Client:
    def __init__(self, ctx: dict | None = None):
        self.pool = ctx['pool'] if ctx is not None else current_app.pool
        self.insert = self.Insert(self)
        self.update = self.Update(self)
        self.delete = self.Delete(self)
        self.fetch = self.Fetch(self)

    class Insert:
        def __init__(self, parent):
            self.pool = parent.pool

        async def signup_user(self, user_creds):
            async with self.pool.acquire() as conn:
                await conn.begin()
                async with conn.cursor() as cursor:
                    try:
                        await cursor.execute(
                            '''
                            INSERT INTO users(user_id, user_password)
                            VALUES(%s, %s)
                            ''',
                            (user_creds.get('user_id'), user_creds.get('hashed_password'))
                        )

                        await cursor.execute(
                            '''
                            INSERT INTO user_creds(
                                user_id,
                                user_name,
                                phone_number,
                                phone_number_lookup,
                                user_email,
                                email_lookup,
                                user_designation,
                                created_at
                            )
                            VALUES(%s, %s, %s, %s, %s, %s, %s, CURDATE())
                            ''',
                            (user_creds['user_id'],
                             user_creds['user_name'],
                             user_creds['phone_number'],
                             user_creds['phone_number_lookup'],
                             user_creds['user_email'],
                             user_creds['email_lookup'],
                             user_creds.get('user_designation')
                            )
                        )

                        await conn.commit()

                    except Exception as e:
                        await conn.rollback()
                        print(f'Error encountered while signing up user: {e}')
                        print_exc()
                        return e.args[0]
            return 'ok'

    class Update:
        def __init__(self, parent):
            self.pool = parent.pool

    class Delete:
        def __init__(self, parent):
            self.pool = parent.pool

    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool

        async def userid_by_email(self, email):
            async with self.pool.acquire() as conn:
                async with conn.cursor(cursor=DictCursor) as cursor:
                    userid = None
                    try:
                        await cursor.execute(
                            '''
                            select user_id from user_creds where email_lookup=%s
                            ''',
                            (create_hash(email), )
                        )
                        userid = await cursor.fetchone()
                        userid = userid.get('user_id')
                    except Exception as e:
                        print(f"error while checking the checking the credentials for login as\n{e}")
                    return userid

        async def user_password(self, userid: str) -> dict:
            async with self.pool.acquire() as conn:
                async with conn.cursor(DictCursor) as cursor:
                    try:
                        await cursor.execute(
                            '''
                            SELECT user_password
                            FROM users
                            WHERE user_id=%s
                            ''',
                            (userid)
                        )
                        result = await cursor.fetchone()
                        return result
                    except Exception as e:
                        print(f'error occurred while checking the password as {e}')
                        return {}
