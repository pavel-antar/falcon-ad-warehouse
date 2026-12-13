"""Source contracts. Field order matters for CSV; identifiers stay strings."""

CSV_FIELDS = {
    "orders": "order_id site_id placement_id customer_id created_at amount currency payment_type",
    "placement": "id name type template is_test_mode site_id surface_type user_initiated created_at updated_at",
    "site": "id name domain status ads_enabled category_id publisher_id order_volume average_order created_at updated_at",
    "publisher": "id name status ads_enabled seller rev_share_percentage platform_id created_at updated_at",
    "platform": "id name is_active",
    "category": "id name parent_category_id",
    "banner": "id name title weight campaign_id is_active banner_type created_at updated_at",
    "campaign": "id name category_id weight priority cpa cpa_source advertiser_id created_at updated_at",
    "advertiser": "id name payout created_at updated_at",
}

CSV_TYPES = {
    **dict.fromkeys(("created_at", "updated_at"), "timestamp"),
    **dict.fromkeys(("ads_enabled", "is_active", "is_test_mode", "user_initiated"), "boolean"),
    **dict.fromkeys(("amount", "order_volume", "average_order", "rev_share_percentage",
                     "weight", "cpa", "payout"), "double"),
}

PARQUET_SCHEMAS = {
    "impressions": "impression_id string, fid string, placement_id string, banner_id string, created_at timestamp_ntz, status string",
    "clicks": "click_id string, fid string, created_at timestamp_ntz, status string",
    "postbacks": "postback_id string, fid string, created_at timestamp_ntz, revenue double, postback_source string",
}

REQUEST_SCHEMA = """
    request_id string, placement_id string, created_at timestamp, customer_id string,
    session_id string, user_agent string, city string, state string, country string,
    has_preview boolean, data struct<
        orderData:map<string,string>, userIdentifiers:map<string,string>,
        hasPartnerOffer:boolean, pubSub1:string, pubSub2:string, offerCount:bigint,
        isGdprUser:boolean, template:bigint
    >, _corrupt_record string
"""
ENRICHMENT_SCHEMA = """
    id string, {entity}_id string, created_at timestamp, updated_at timestamp,
    resolved_domain string, main_category string, subcategory string,
    desktop_traffic_share double, mobile_traffic_share double, male_share double,
    female_share double, age_18_to_24 double, age_25_to_34 double, age_35_to_44 double,
    age_45_to_54 double, age_55_to_64 double, age_65_plus double, top_country string,
    _corrupt_record string
"""

SOURCE_KEYS = {
    "orders": ["site_id", "order_id"], "requests": ["request_id"],
    "impressions": ["impression_id"], "clicks": ["click_id"], "postbacks": ["postback_id"],
}


TABLE_FILES = {
    "requests": "requests/*.jsonl.gz",
    "impressions": "impressions/*.parquet",
    "clicks": "clicks/*.parquet",
    "postbacks": "postbacks/*.parquet",
    "orders": "orders.csv",
    "placement": "dims/placement.csv",
    "site": "dims/site.csv",
    "publisher": "dims/publisher.csv",
    "platform": "dims/platform.csv",
    "category": "dims/category.csv",
    "banner": "dims/banner.csv",
    "campaign": "dims/campaign.csv",
    "advertiser": "dims/advertiser.csv",
    "site_enrichment": "enrichment/site_enrichment.jsonl",
    "campaign_enrichment": "enrichment/campaign_enrichment.jsonl",
}
