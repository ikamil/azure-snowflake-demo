/*
 * Data Vault 2.0 — Satellite Table: HSAT_PRODUCT_DETAILS
 *
 * Demonstrates:
 * - HASHDIFF for change data capture (detect attribute changes)
 * - Descriptive attributes linked to a hub via hash key
 * - SHA1 hash of all descriptive columns for efficient comparison
 * - REF_LOAD_METADATA for audit trail (run_id, file, execution_date)
 * - Only inserts new rows when attributes have changed (SCD Type 2)
 *
 * Satellite tables store descriptive attributes that change over time.
 * A new row is inserted only when HASHDIFF differs from the latest record.
 */

MERGE INTO {{ database }}.DV_RAW.HSAT_PRODUCT_DETAILS AS tgt
USING (
    SELECT
        SHA1(UPPER(TRIM($1:product_code::STRING)))  AS HKEY_PRODUCT,
        SHA1(
            COALESCE($1:product_name::STRING, '') || '|' ||
            COALESCE($1:category::STRING, '') || '|' ||
            COALESCE($1:subcategory::STRING, '') || '|' ||
            COALESCE($1:brand::STRING, '') || '|' ||
            COALESCE($1:size::STRING, '') || '|' ||
            COALESCE($1:unit_of_measure::STRING, '')
        )                                            AS HASHDIFF,
        $1:product_name::STRING                      AS PRODUCT_NAME,
        $1:category::STRING                          AS CATEGORY,
        $1:subcategory::STRING                       AS SUBCATEGORY,
        $1:brand::STRING                             AS BRAND,
        $1:size::STRING                              AS SIZE,
        $1:unit_of_measure::STRING                   AS UNIT_OF_MEASURE,
        '{{ rec_src }}'                              AS REC_SRC,
        METADATA$FILENAME                            AS FILE_SRC,
        OBJECT_CONSTRUCT(
            'run_id', '{{ run_id }}',
            'file_src', METADATA$FILENAME,
            'execution_date', '{{ execution_date }}'
        )                                            AS REF_LOAD_METADATA,
        CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP()) AS LOAD_DTS
    FROM @{{ stage }}/{{ stage_path }}
        (FILE_FORMAT => '{{ file_format }}')
    WHERE $1:product_code IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY SHA1(UPPER(TRIM($1:product_code::STRING)))
        ORDER BY METADATA$FILE_ROW_NUMBER DESC
    ) = 1
) AS src
ON  tgt.HKEY_PRODUCT = src.HKEY_PRODUCT
AND tgt.HASHDIFF = src.HASHDIFF
AND tgt.LOAD_DTS = (
    SELECT MAX(LOAD_DTS)
    FROM {{ database }}.DV_RAW.HSAT_PRODUCT_DETAILS sub
    WHERE sub.HKEY_PRODUCT = tgt.HKEY_PRODUCT
)
WHEN NOT MATCHED THEN
    INSERT (
        HKEY_PRODUCT, HASHDIFF, PRODUCT_NAME, CATEGORY, SUBCATEGORY,
        BRAND, SIZE, UNIT_OF_MEASURE, REC_SRC, FILE_SRC,
        REF_LOAD_METADATA, LOAD_DTS
    )
    VALUES (
        src.HKEY_PRODUCT, src.HASHDIFF, src.PRODUCT_NAME, src.CATEGORY, src.SUBCATEGORY,
        src.BRAND, src.SIZE, src.UNIT_OF_MEASURE, src.REC_SRC, src.FILE_SRC,
        src.REF_LOAD_METADATA, src.LOAD_DTS
    );
