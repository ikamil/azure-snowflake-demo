/*
 * Data Vault 2.0 — Link Table: L_PRODUCT_LOCATION
 *
 * Demonstrates:
 * - Composite hash key from multiple business keys
 * - Linking two hub entities (H_PRODUCT + H_LOCATION)
 * - MERGE INTO for idempotent link loading
 * - SHA1 concatenation pattern for link hash keys
 *
 * Link tables capture relationships between hub entities.
 * One row per unique (product_code, location_code) combination.
 */

MERGE INTO {{ database }}.DV_RAW.L_PRODUCT_LOCATION AS tgt
USING (
    SELECT DISTINCT
        SHA1(
            UPPER(TRIM($1:product_code::STRING)) || '|' ||
            UPPER(TRIM($1:location_code::STRING))
        )                                              AS HKEY_L_PRODUCT_LOCATION,
        SHA1(UPPER(TRIM($1:product_code::STRING)))     AS HKEY_PRODUCT,
        SHA1(UPPER(TRIM($1:location_code::STRING)))    AS HKEY_LOCATION,
        '{{ rec_src }}'                                AS REC_SRC,
        METADATA$FILENAME                              AS FILE_SRC,
        CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())   AS LOAD_DTS
    FROM @{{ stage }}/{{ stage_path }}
        (FILE_FORMAT => '{{ file_format }}')
    WHERE $1:product_code IS NOT NULL
      AND $1:location_code IS NOT NULL
    GROUP BY
        UPPER(TRIM($1:product_code::STRING)),
        UPPER(TRIM($1:location_code::STRING)),
        FILE_SRC
) AS src
ON tgt.HKEY_L_PRODUCT_LOCATION = src.HKEY_L_PRODUCT_LOCATION
WHEN NOT MATCHED THEN
    INSERT (HKEY_L_PRODUCT_LOCATION, HKEY_PRODUCT, HKEY_LOCATION, REC_SRC, FILE_SRC, LOAD_DTS)
    VALUES (src.HKEY_L_PRODUCT_LOCATION, src.HKEY_PRODUCT, src.HKEY_LOCATION, src.REC_SRC, src.FILE_SRC, src.LOAD_DTS);
