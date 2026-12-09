from integrations.sales_channels.shopify.client import ShopifyGraphQLClient


async def upload_images(product_id: int, variant_id: int, images_obj: dict[str, str]):
    query = '''mutation ProductVarantImageUploadmutation($productId: ID!, $variants: [ProductVariantsBulkInput!]!, $mediaLength: Int=20){
        productVariantsBulkCreate(productId: $productId, variants: $variants){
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
        }
    }
    '''