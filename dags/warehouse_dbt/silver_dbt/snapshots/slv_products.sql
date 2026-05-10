{% snapshot dim_product %}

{{
    config(
        target_database='warehouse',
        target_schema='slv',
        unique_key='product_id',

        strategy='check',
        check_cols=[
			'product_id',
            'product_category_name',
            'product_name_lenght'
            'product_description_lenght',
            'product_photos_qty',
            'product_weight_g',
            'product_length_cm',
            'product_height_cm',
            'product_width_cm',
		]
    )
}}

select  *
        -- audit
        {{ dbt_date.now() }} as created_at,
        {{ dbt_date.now() }} as updated_at
from    {{source('source_bronze_snapshot','product')}}

{% endsnapshot %}