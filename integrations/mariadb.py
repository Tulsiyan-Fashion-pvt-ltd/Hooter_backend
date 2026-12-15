
from quart import current_app
from asyncmy.cursors import DictCursor

class Client:
    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool
        self.fetch = self.Fetch(self)

    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool

        async def brand_connections(self, brand_id: str) -> list:
            pool = self.pool

            async with pool.acquire() as conn:
                async with conn.cursor(cursor=DictCursor) as cursor:
                    try:
                        await cursor.execute("""
                            SELECT
                                CASE WHEN flipkart.seller_id THEN 'connected' ELSE 'not_connected' END as flipkart,
                                CASE WHEN shopify.store_id THEN 'connected' ELSE 'not_connected' END as shopify

                                FROM brand
                                LEFT JOIN shopify_stores as shopify
                                    ON shopify.brand_id = brand.brand_id
                                LEFT JOIN flipkart_sellers as flipkart
                                    ON flipkart.brand_id = brand.brand_id
                                WHERE
                                    brand.brand_id = %s
                        """, (brand_id,))

                        integrations = await cursor.fetchone()
                        return{'status': 'ok', 'value': integrations}
                    except Exception as e:
                        print(f"Error fetching brand integrations: {str(e)}")
                        return {'status': 'failed', 'error': e.args[0]}
