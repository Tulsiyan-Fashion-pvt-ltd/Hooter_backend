from ... import mariadb as images_sql




async def upload_product_image(usku_id):
    images = await images_sql.Fetch().image(usku_id)
    