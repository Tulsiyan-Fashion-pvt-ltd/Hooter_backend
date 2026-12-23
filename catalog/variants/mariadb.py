from quart import current_app
from asyncmy.cursors import DictCursor
from traceback import print_exc
from typing import Literal
from config import _allow_max_records_per_page
from os import getenv
from dotenv import load_dotenv
from .helper import clean_weight, remove_all_whitespaces_from_tags, create_usku
from utils.text import Format


load_dotenv()

class Client:
    def __init__(self, cursor=None, ctx: dict | None = None):
        """
        Initialize SQL query client and pass cursor to execute sql query
        """
        self.cursor=cursor
        self.insert = self.Insert(self)
        self.update = self.Update(self)
        self.delete = self.Delete(self)
        self.fetch = self.Fetch(self)



    class Insert:
        def __init__(self, parent):
            self.cursor = parent.cursor

        
        async def variant(self, variant: dict[Literal[
                                                        'sku_id',
                                                        'variant_title',
                                                        'variant_desc',
                                                        'price',
                                                        'compared_price',
                                                        'purchasing_cost',
                                                        'vendor'
                                                    ]
                                                ], 
                            variant_id: str, brand_id: str) -> int:
            """
            Add new variant variant and get usku_id

            Returns:
                variant_id: int
            """
            query = '''
                INSERT INTO
                    usku_record(
                        usku_id,
                        variant_id,
                        brand_id,
                        sku_id,
                        variant_title,
                        variant_desc,
                        price,
                        compared_price ,
                        purchasing_cost ,
                        vendor
                    )
                VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                '''
            values=(
                create_usku(),
                variant_id,
                brand_id,
                variant['sku_id'],
                Format(variant['variant_title']).natural(),
                Format(variant['variant_desc']).natural(),
                variant['price'],
                variant.get('compared_price'),
                variant.get('purchasing_cost'),
                variant.get('vendor')
            )
            await self.cursor.execute(query, values)
            return values[0]


        async def variant_codes(self, usku_id: str, codes: dict):
            """
            Add variant variant's identification codes

            Args:
                usku_id: Universal variant ID
                codes:  Variant ID codes
                    - ean
                    - hsn
                    - gtin
                    - isbn
            """
            query = '''
            INSERT INTO usku_codes(
                usku_id,
                ean,
                hsn,
                gtin,
                isbn
            )
            VALUES(%s, %s, %s, %s, %s, %s)
            '''
            values=(
                usku_id,
                codes.get('ean'),
                codes.get('hsn'),
                codes.get('gtin'),
                codes.get('isbn'),
            )
            await self.cursor.execute(query, values)
            return None



    class Update:
        def __init__(self, parent):
            self.cursor = parent.cursor


        async def status_complete(self, usku_id: str):
            query = '''update usku_record set status="completed"
                    where  usku_id=%s
                    '''
            values = (usku_id,)
            await self.cursor.execute(query, values)
            return None

                
        async def variant(self, usku_id: str, listing_attributes: dict[Literal['sku_id',
                                                                                'variant_title',
                                                                                'variant_desc',
                                                                                'price',
                                                                                'compared_price',
                                                                                'purchasing_cost',
                                                                                'vendor'
                                                                            ]
                                                                        ]) -> None:
            '''Formating the attributes and values'''
            formated_filtered_attributes = [] # this will strong something like price = %s
            filtered_values = []  # keys in the same order as formatted attributes
            variant_updated_data = {}

            for key in listing_attributes.keys():
                formated_filtered_attributes.append(f"{key} = %s")
                value = listing_attributes.get(key) if listing_attributes.get(key) not in ['variant_desc', 'variant_title', 'vendor'] else Format.natural(listing_attributes.get(key))
                filtered_values.append(value)
                variant_updated_data[key] = value

            query = f'''
                UPDATE 
                    usku_record
                SET
                    {",".join(formated_filtered_attributes)}
                WHERE usku_id = %s
            '''
            values = [*filtered_values, usku_id]
            await self.cursor.execute(query, values)
            return None



    class Delete:
        def __init__(self, parent):
            self.cursor = parent.cursor


        async def variant(self, usku_id: str):
            query = '''delete from usku_record
                        where usku_id=%s
                    '''
            values = (usku_id, )
            await self.cursor.execute(query, values)
            return None



    class Fetch:
        def __init__(self, parent):
            self.cursor = parent.cursor


        async def exists_sku_id(self, sku_id, brand_id):
            query = '''select 1 as found, usku_id from usku_record where sku_id=%s and brand_id=%s'''
            values = (sku_id, brand_id)

            await self.cursor.execute(query, values)
            sku = await self.cursor.fetchone()
            if sku:
                return True
            else:
                return False


        async def exists_usku_id(self, usku_id):
            query = '''SELECT 1 FROM usku_record WHERE usku_id = %s'''
            await self.cursor.execute(query, (usku_id, ))
            usku = await self.cursor.fetchone()
            return True if usku and usku.get('1') else False


        async def product_id(self, usku_id: str) -> str:
            """
            Fetches the Product Id for the given USKU ID

            Returns:
                product_id(str)
            """
            query = '''
                SELECT product_id
                FROM usku_id
                WHERE usku_id = %s
            '''
            value = (usku_id, )
            await self.cursor.execute(query, value)
            result = await self.cursor.fetchone()
            return result.get('variant_id')

                        
        async def sku_id(self, usku_id: str) -> str:
            """
            Get SKU ID of the variant

            Args:
                usku_id: Universally unique SKU ID

            Returns:
                sku_id(str)
            """
            query = '''
                SELECT sku_id
                FROM usku_record
                WHERE usku_id = %s
            '''
            values = (usku_id, )
            await self.cursor.execute(query, values)
            sku = await self.cursor.fetchone()
            return sku.get('sku_id')


        async def listing(self, usku_id: str) -> dict:
            query = '''
                SELECT
                    v.sku_id,
                    COALESCE(v.variant_title, p.variant_title) as variant_title,
                    COALESCE(v.variant_desc, p.variant_desc) as variant_desc,
                    v.vendor,
                    v.tags,
                    v.price,
                    v.compared_price,
                    v.purchasing_cost,
                    v.created_at,
                    v.updated_at,
                    v.status
                FROM 
                    catalog_variants as p
                INNER JOIN
                    usku_record as v
                    ON 
                        v.variant_id = p.variant_id
                WHERE 
                    v.usku_id = %s
            '''
            values = (usku_id, )
            await self.cursor.execute(query, values)
            catalog = await self.cursor.fetchone()
            return catalog


        async def codes(self, usku_id: str) -> dict[Literal['ean', 'gtin', 'hsn', 'isbn']]:
            query = '''
                SELECT
                    ean,
                    hsn,
                    gtin,
                    isbn
                FROM 
                    usku_codes
                WHERE 
                    usku_id = %s        
            '''
            values = (usku_id, )
            await self.cursor.execute(query, values)
            return None


        async def variants(self, brand_id: str, conditions: dict[str, str|int]) -> list[dict[str, str|int]]:
            """Show the list of uploaded catalog"""
            '''formatting order by input'''
            if 'updated_at' == conditions.get('order') or not conditions.get('order'):
                conditions['order'] = 's.updated_at'
            elif 'created_at' == conditions.get('order'):
                conditions['order'] = 's.created_at'
            else:
                raise ValueError("Invalid order for sorting")

            if conditions.get('limit') > _allow_max_records_per_page:
                raise ValueError('Limit can not exceed max limit ', _allow_max_records_per_page)

            items_query = f'''
                SELECT 
                    CONCAT('{getenv('APP_DOMAIN')}/',url.image_url) as image_url, 
                    s.usku_id, 
                    s.sku_id,
                    COALESCE(s.variant_title, p.variant_title) as variant_title,
                    s.compared_price, 
                    s.price, 
                    s.purchasing_cost, 
                    s.status,
                    p.type_id, 
                    p.type_name,
                    s.created_at, 
                    s.updated_at
                FROM usku_record as s
                INNER JOIN 
                    catalog_variants as p 
                    ON s.variant_id = p.variant_id
                LEFT JOIN 
                    variant_images img 
                    ON img.usku_id = s.usku_id
                    AND
                    img.image_type="main"
                LEFT JOIN 
                    image_urls url 
                    ON url.image_id = img.id
                    AND
                    url.image_variation = "webp_card"
                WHERE
                    s.brand_id =  %s
                    AND (%s Is NULL OR p.type_name = %s)
                    AND (%s Is NULL OR s.status = %s)
                ORDER BY {conditions.get('order')}
                DESC
                LIMIT %s OFFSET %s
            '''

            items_values = (brand_id, conditions.get('type_name'), conditions.get('type_name'),
                            conditions.get('status'), conditions.get('status'),
                            conditions.get('limit', '8'), conditions.get('offset', '0'))

            '''fetch the page data
            for the pagitation we need to have more data of the page'''
            page_query = f'''SELECT count(usku_id) AS total_items
                    FROM usku_record
                    WHERE
                    brand_id =  %s
                    AND (%s Is NULL OR type_name = %s)
                    AND (%s Is NULL OR status = %s)
                    '''

            page_value = (brand_id, conditions.get('type_name'), conditions.get('type_name'),
                            conditions.get('status'), conditions.get('status'))

            await self.cursor.execute(items_query, items_values)
            catalog_data = await self.cursor.fetchall()

            await self.cursor.execute(page_query, page_value)
            page_data = await self.cursor.fetchone()
            return {"catalog_data": catalog_data, "page_data": page_data}


        async def catalog_upload_count(self, brand_id: str) -> dict[Literal['pending', 'completed', 'total'], int]:
            """Show the count of uploaded variants in the catalog in
            `pending`, `completed` status and `total` variant upload for the brand
            """
            query = '''
                SELECT 
                    CAST(COALESCE(SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END), 0) AS SIGNED) AS pending,
                    CAST(COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0) AS SIGNED) AS completed,
                    COUNT(usku_id) AS total
                FROM usku_record
                WHERE brand_id = %s
            '''
            await self.cursor.execute(query, (brand_id, ))
            catalog_data = await self.cursor.fetchone()
            return catalog_data


        async def type_id(self, usku_id: str) -> str:
            """Get the shopify taxonomy category ID from the `usku_recrod`
            Returns:
                Variants type_id
            """
            query = '''
                SELECT 
                    type_id 
                FROM usku_record
                WHERE usku_id = %s
            '''
            values = (usku_id, )
            await self.cursor.execute(query, values)
            id = await self.cursor.fetchone()
            return  id.get('type_id')
