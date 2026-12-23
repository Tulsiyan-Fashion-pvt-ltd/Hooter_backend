from quart import current_app, session, jsonify, request
from asyncmy.cursors import DictCursor
from traceback import print_exc
from functools import wraps
from inspect import signature
from async_lru import alru_cache

@alru_cache(maxsize=128, ttl=500)
async def product_access(product_id: str, brand_id: str) -> bool:
    '''Checks whether the `product_id` belongs to the specified brand ID or not
    
    Args:
        product_id: globally unique identifier for the product
        brand_id: Unique identifier for the brand
        
    Returns:
        - `True` -> If yes
        - `False` -> If no
    '''
    pool = current_app.pool
    async with pool.acquire() as connection:
        try:
            async with connection.cursor(cursor=DictCursor) as cursor:
                query = '''SELECT 1 FROM catalog_products
                    WHERE product_id = %s and brand_id = %s'''
                value = (product_id, brand_id)

                await cursor.execute(query, value)
                belongs = await cursor.fetchone()

                if belongs:
                    return True
                else:
                    return False
        except Exception as e:
            print(e)
            print_exc
            return "error"




def product_api_access_required(func):
    @wraps(func)
    async def wrapper(*args, **kwargs):
        if not kwargs.get('product_id'):
            return await func(*args, **kwargs)
        
        try:
            has_access = await product_access(kwargs.get('product_id'), session.get('brand'))
            if has_access == True:
                return await func(*args, **kwargs)
            elif has_access == False:
                return jsonify({'status': 'unauthorized', "message": "Invalid USKU ID for the brand"}), 401
            else:
                return jsonify({'status': "error", "message": "Unexpected internal server error occured"}), 500
        except Exception as e:
            print_exc
            print(e)
            return jsonify({'status': "error", "message": "Unexpected internal server error occured"}), 500

    return wrapper
