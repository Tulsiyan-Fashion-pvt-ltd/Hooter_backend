from integrations.sales_channels.shopify.client import ShopifyGraphQLClient
from typing import Literal



async def upload_images(store_id: int, product_id: int, variant_id: int, images: list[dict[str, str|int]]) -> list[dict[Literal['image_id', 'shopify_image_id'], str]]:
    '''
    Upload variant images to shopify

    Args:
        store_id: Shopify store ID
        product_id: Shopify product ID for that store
        variant_id: Variant Id of the specified product
        images: List of image objects with keys `image_id`, `image_type`, `image_url(original urls)`
    Returns:
        list[dict]
    '''
    query = '''mutation ProductVarantImageUploadmutation($media: [CreateMediaInput!], $productId: ID!, $variants: [ProductVariantsBulkInput!]!, $mediaLength: Int=20){
        productVariantsBulkUpdate(media: $media, productId: $productId, variants: $variants){
            productVariants{
                media(first: $mediaLength){
                    nodes{
                        id
                        mediaErrors{
                            message
                        }
                    }
                }
            }
            userErrors {
              field
              message
            }
        }
    }
    '''
    mediaLength = len(images)
    variables = {
        "media": [
            {
                "alt": f"{image['image_type'].capitalize().replace('_', ' ')} view",
                "mediaContentType": "IMAGE",
                "originalSource": image['image_url'],
            }
            for image in images
        ],
        "productId": product_id,
        "variants": [
            {
                "id": variant_id,
                "mediaSrc": [
                    image['image_url']
                    for image in images
                ]
            }
        ],
        "mediaLength": mediaLength
    }
    
    response = await ShopifyGraphQLClient(store_id).query(query, variables)
    if response.get('userErrors'):
        raise Exception(response.get('userErrors'))

    image_ids = [
        {
            "image_type": images[index]['image_type'],
            "shopify_image_id": node.get('id')
        }
        for index, node in enumerate(response.get('productVariants').get('nodes'))
    ]
    print(image_ids)
    return image_ids