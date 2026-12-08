from integrations.sales_channels.shopify.client import ShopifyGraphQLClient




async def create_product(store_id: int, type_id: str, listing_data: dict, category_data: dict) -> str|int:
    """Create product in shopify using shopify graphql admin api
    
    Returns:
        product ID from shopify
    """
    query = """
        mutation createProductAsynchronous($productSet: ProductSetInput!, $synchronous: Boolean!) {
        productSet(synchronous: $synchronous, input: $productSet) {
            product {
                id
            }
            userErrors {
                field
                message
            }
        }
    }
    """
    variables = {
            "synchronous": True,
            "productSet": {
                "title": listing_data.get("product_title"),
                "category": type_id,
                "descriptionHtml": f'<p>{listing_data.get("product_desc")}</p>',
                # "productType": ,
                "status": "ACTIVE",
                "tags": listing_data.get("tags").split(',') if listing_data.get('tags') else None,
                "vendor": listing_data.get("vendor"),
                "metafields": [
                    {
                        "namespace": "H0oter",
                        "key": key,
                        "value": str(category_data.get(key)),
                        "type": "single_line_text_field"
                    }
                    for key in category_data.keys()
                    if category_data.get(key)
                ],
                "productOptions": [
                    {
                    "name": "Title",
                    "values": [
                        {"name": listing_data.get("product_title")}
                    ]}
                ],
                "variants": [
                    {
                        "compareAtPrice": float(listing_data['compared_price']),
                        "price": float(listing_data['price']),
                        "sku": listing_data['sku_id'],
                        "optionValues": [
                            {
                                "optionName": "Title",
                                "name": listing_data.get("product_title")
                            }
                        ]
                    }
                ]
            }
        }
    shopify_client = ShopifyGraphQLClient(store_id)
    response = await shopify_client.query(query, variables)
    if response.get('error'):
        raise Exception({'message': 'Product shopify upload failed', 'code': '50260f2d', 'error': response.get('error')})
    if response.get('data') :
        response = response.get('data')
        if response.get("productSet"):
            if response.get("productSet").get("userErrors") != []:
                raise Exception({'message': 'Shopify product create failed', 'code': '39596a1b', 'error': response.get("productSet").get("userErrors")})

            return response.get("productSet").get("product").get("id")

    raise Exception({'message': 'Shopify product create failed', 'error': response, 'code': '7d4722a2'})
    