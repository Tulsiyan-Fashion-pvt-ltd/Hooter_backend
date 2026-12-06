from platforms.shopify.client import ShopifyGraphQLClient




async def create_product(store_id: int, type_id: str, listing_data: dict) -> str|int:
    """Create product in shopify using shopify graphql admin api
    
    Returns:
        product ID from shopify
    """
    query = """
        mutation ProductCreate($product: ProductCreateInput!, $media: [CreateMediaInput!]) {
        productCreate(product: $product, , media: $media) {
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
            "product": {
                "title": listing_data.pop("product_title"),
                "category": type_id,
                "descriptionHtml": f'<p>{listing_data.pop("product_desc")}</p>',
                # "productType": ,
                "status": "ACTIVE",
                "tags": listing_data.pop("tags"),
                "vendor": listing_data.pop("vendor")
            }
        }

    shopify_client = ShopifyGraphQLClient(store_id)
    response = await shopify_client.query(query, variables)

    if response.get('error'):
        raise Exception({'message': 'Product shopify upload failed', 'code': '50260f2d', 'error': response.get('error')})
    if response.get('data') :
        response = response.get('data')
        if response.get("productCreate").get("userErrors") != []:
            raise Exception({'message': 'Shopify product create failed', 'code': '39596a1b', 'error': response.get("productCreate").get("userErrors")})

        return response.get("productCreate").get("product").get("id")

    raise Exception({'message': 'Shopify product create failed', 'error': response, 'code': '7d4722a2'})
    