/*
 * Data Vault 2.0 — Hub Table: H_PRODUCT
 *
 * Demonstrates:
 * - MERGE INTO pattern for idempotent hub loading
 * - SHA1 hash key generation from business key
 * - Snowflake stage (@cloud_stage) as source
 * - Audit columns: LOAD_DTS, REC_SRC, FILE_SRC
 * - Jinja2 template variables for dynamic path resolution
 *
 * Hub tables store unique business keys with no descriptive attributes.
 * One row per distinct product_code, regardless of source system.
 */

MERGE INTO {{ database }}.DV_RAW.H_PRODUCT AS tgt
USING (
    SELECT DISTINCT
        SHA1(UPPER(TRIM($1:product_code::STRING)))   AS HKEY_PRODUCT,
        UPPER(TRIM($1:product_code::STRING))          AS PRODUCT_CODE,
        '{{ rec_src }}'                                AS REC_SRC,
        METADATA$FILENAME                              AS FILE_SRC,
        SHA1($1)                                       AS SRCLN_HASH,
        CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())   AS LOAD_DTS
    FROM @{{ stage }}/{{ stage_path }}
        (FILE_FORMAT => '{{ file_format }}')
    WHERE $1:product_code IS NOT NULL
    GROUP BY PRODUCT_CODE, FILE_SRC
) AS src
ON tgt.HKEY_PRODUCT = src.HKEY_PRODUCT
WHEN NOT MATCHED THEN
    INSERT (HKEY_PRODUCT, PRODUCT_CODE, REC_SRC, FILE_SRC, SRCLN_HASH, LOAD_DTS)
    VALUES (src.HKEY_PRODUCT, src.PRODUCT_CODE, src.REC_SRC, src.FILE_SRC, src.SRCLN_HASH, src.LOAD_DTS);
