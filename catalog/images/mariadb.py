from quart import current_app
from asyncmy.cursors import DictCursor
from os import getenv
from dotenv import load_dotenv
from typing import Literal

load_dotenv()



class Client:
    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool
        self.insert = self.Insert(self)
        self.delete = self.Delete(self)
        self.fetch = self.Fetch(self)


    class Insert:
        def __init__(self, parent):
            self.pool = parent.pool

        async def image(self, img_obj: dict) -> dict:
            pool = self.pool
            async with pool.acquire() as connection:
                await connection.begin()
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        usku_id = img_obj.get("usku_id")
                        image_urls = img_obj.get("url")
                        image_type = img_obj.get("type")
                        image_order = img_obj.get("order")

                        '''Inserting record in product_images'''
                        query = '''insert into product_images(usku_id, image_type,  image_order)
                                    values(%s, %s, %s)
                                '''
                        values = (usku_id, image_type, image_order)
                        await cursor.execute(query, values)

                        id = cursor.lastrowid
                        '''Adding relational data to image_urls'''
                        query = '''insert into image_urls (image_id, image_variation, image_url)
                                values(%s, %s, %s)'''
                        values = [(id, key, image_urls.get(key))   for key in image_urls]
                        await cursor.executemany(query, values)

                        await connection.commit()
                        return {"response": "ok", "error": None}

                except Exception as e:
                    await connection.rollback()
                    print(f"error encountered while adding a single product\n{e}")
                    return {"error": e.args[0]}

        async def variant_images(self, product_usku_id: str, variant_usku_id: str) -> dict[Literal['status', 'value', 'error'], any]:
            """
            Copy images from product usku_id to variant_usku_id
            """


    class Delete:
        def __init__(self, parent):
            self.pool = parent.pool

        async def image(self, usku_id: str, image_type: str) -> dict[str, str | None]:
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = f'''delete from product_images where usku_id=%s
                                and image_type = %s
                                '''
                        values = (usku_id, image_type)

                        await cursor.execute(query, values)
                        return {"error": None}
                except Exception as e:
                    print(f"error occured while deleting the images of {usku_id}\n{e}")
                    return {"error": e.args[0]}

        async def all_image(self, usku_id: str) -> dict[str, str] | dict[str, None]:
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = f'''delete from product_images where usku_id=%s
                                '''
                        values = (usku_id, )

                        await cursor.execute(query, values)
                        return {"error": None}
                except Exception as e:
                    print(f"error occured while deleting the images of {usku_id}\n{e}")
                    return {"error": e.args[0]}


    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool

        async def image(self, usku_id: str, type: str = None, variation: str| None = None) -> list[dict[str, str]] | str:
            """Fetch image urls from for the given usku id that
            later can be use to download the images from the s3 server.

            Args:
                usku_id: universal sku id of the product:
                type: image type of the url e.g. front | back| zoomed etc
                variation: image variation like original | high_resol_webp | low_resol_webp | webp_card

            Returns:
                list[dict[str, str]]:
                    if the the image `type` is provided then it returns a list containing
                    dict or keys `image_variation`, `image_url` and `image_order`

                list[dict[str, str| int]]:
                    if the image `type` is not provided then it returns a `list` containing a `dict`
                    of keys as `image_type`(str), `image_variation`(str), `image_url`(str), `image_order`(str)

                `literal["error"]`: on failure
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        select = [
                            'url.image_id',
                            'url.image_variation',
                            f"CONCAT('{getenv('APP_DOMAIN')}/',url.image_url) as image_url",
                            'image.image_order'
                        ]
                        conditions = [
                            "image.usku_id=%s"
                        ]
                        values = [usku_id]

                        if type:
                            conditions.append("image.image_type=%s")
                            values.append(type)
                        else:
                            select.append('image.image_type')

                        if variation:
                            conditions.append('url.image_variation=%s')
                            values.append(variation)

                        query = f'''
                            SELECT
                                {(',').join(select)}
                            FROM
                                product_images as image
                            JOIN
                                image_urls as url
                                on
                                url.image_id = image.id
                            WHERE
                                {(' AND ').join(conditions)}
                            '''

                        await cursor.execute(query, values)
                        urls = await cursor.fetchall()
                        return urls
                except Exception as e:
                    print(f"error occured while fetching the image urls\n{e}")
                    return "error"
