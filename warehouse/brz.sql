CREATE SCHEMA brz AUTHORIZATION pg_database_owner;

CREATE TABLE brz.customers (
    customer_id             VARCHAR(50),
    customer_unique_id      VARCHAR(50),
    customer_zip_code_prefix VARCHAR(100),
    customer_city           VARCHAR(100),
    customer_state          VARCHAR(100),
);

CREATE TABLE brz.sellers (
    seller_id               VARCHAR(50),
    seller_zip_code_prefix  INT          NULL,
    seller_city             VARCHAR(500) NULL,
    seller_state            VARCHAR(100)  NULL,
);

CREATE TABLE brz.geolocation (
    geolocation_zip_code_prefix INT          NULL,
    geolocation_lat             NUMERIC(18, 15) NULL,
    geolocation_lng             NUMERIC(18, 15) NULL,
    geolocation_city            VARCHAR(500) NULL,
    geolocation_state           VARCHAR(100)  NULL
);

CREATE TABLE brz.product_category_name_translation (
    product_category_name         VARCHAR(500) NOT NULL,
    product_category_name_english VARCHAR(500) NOT NULL,
);

CREATE TABLE brz.products (
    product_id                  VARCHAR(50)  NOT NULL,
    product_category_name       VARCHAR(100) NULL,
    product_name_lenght         INT          NULL,
    product_description_lenght  INT          NULL,
    product_photos_qty          INT          NULL,
    product_weight_g            INT          NULL,
    product_length_cm           INT          NULL,
    product_height_cm           INT          NULL,
    product_width_cm            INT          NULL,
);

CREATE TABLE brz.orders (
    order_id                        VARCHAR(50)  NOT NULL,
    customer_id                     VARCHAR(50)  NOT NULL,
    order_status                    VARCHAR(20)  NULL,
    order_purchase_timestamp        TIMESTAMP    NULL,
    order_approved_at               VARCHAR(50)  NULL,
    order_delivered_carrier_date    VARCHAR(50)  NULL,
    order_delivered_customer_date   VARCHAR(50)  NULL,
    order_estimated_delivery_date   TIMESTAMP    NULL,
);
CREATE INDEX idx_orders_customer_id ON staging.orders USING btree (customer_id);

CREATE TABLE brz.order_items (
    order_id            VARCHAR(50)    NOT NULL,
    order_item_id       INT            NOT NULL,
    product_id          VARCHAR(50)    NOT NULL,
    seller_id           VARCHAR(50)    NOT NULL,
    shipping_limit_date TIMESTAMP      NULL,
    price               NUMERIC(10, 2) NULL,
    freight_value       NUMERIC(10, 2) NULL,
);
CREATE INDEX idx_order_items_product_id ON staging.order_items USING btree (product_id);
CREATE INDEX idx_order_items_seller_id  ON staging.order_items USING btree (seller_id);

CREATE TABLE brz.order_payments (
    order_id             VARCHAR(50)    NOT NULL,
    payment_sequential   INT            NOT NULL,
    payment_type         VARCHAR(30)    NULL,
    payment_installments INT            NULL,
    payment_value        NUMERIC(10, 2) NULL,
    CONSTRAINT order_payments_pkey PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE brz.order_reviews (
    review_id              VARCHAR(50) NOT NULL,
    order_id               VARCHAR(50) NOT NULL,
    review_score           INT         NULL,
    review_comment_title   VARCHAR(255) NULL,
    review_comment_message TEXT         NULL,
    review_creation_date   TIMESTAMP    NULL,
    review_answer_timestamp TIMESTAMP   NULL,
);
CREATE INDEX idx_order_reviews_order_id ON staging.order_reviews USING btree (order_id);