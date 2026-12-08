// Package sqlfunc is what sqlgen knows about the built-in functions of the supported engines: which are
// aggregates, and which are known not to be. The generator decides with it whether a statement may be split
// into chunks (a call it cannot place in the second set is treated as a possible aggregate), and refuses
// conditions that would collapse rows; sqlgen-verify's tests check both sets against the engines' catalogs.
//
// A name is given in lower case. The dialect is a dialect: value of sqlgen.yaml: postgres and cockroachdb
// share one set, as do mysql and mariadb (TiDB uses the mysql dialect).
//
// Maintaining the sets: an aggregate may be added for a name that only some engine of the family has. A
// scalar name may only be added when no engine of the family has an aggregate of that name.
package sqlfunc

import (
	"slices"
	"strings"
)

type set map[string]bool

func words(lists ...string) set {
	s := set{}
	for _, l := range lists {
		for _, w := range strings.Fields(l) {
			s[w] = true
		}
	}
	return s
}

// PostgreSQL's (pg_proc.prokind = 'a', PostgreSQL 18), the SQL/JSON constructors it parses itself, and
// CockroachDB's own.
var pgAggregates = words(`
	any_value array_agg avg bit_and bit_or bit_xor bool_and bool_or corr count covar_pop covar_samp cume_dist
	dense_rank every json_agg json_agg_strict json_object_agg json_object_agg_strict json_object_agg_unique
	json_object_agg_unique_strict jsonb_agg jsonb_agg_strict jsonb_object_agg jsonb_object_agg_strict
	jsonb_object_agg_unique jsonb_object_agg_unique_strict max min mode percent_rank percentile_cont
	percentile_disc range_agg range_intersect_agg rank regr_avgx regr_avgy regr_count regr_intercept regr_r2
	regr_slope regr_sxx regr_sxy regr_syy stddev stddev_pop stddev_samp string_agg sum var_pop var_samp variance
	xmlagg

	json_arrayagg json_objectagg

	array_cat_agg concat_agg count_rows sqrdiff st_collect st_extent st_makeline st_memcollect st_memunion
	st_union sum_int xor_agg
`)

// MySQL's and MariaDB's aggregate functions, and TiDB's own.
var myAggregates = words(`
	avg bit_and bit_or bit_xor count group_concat json_arrayagg json_objectagg max min std stddev stddev_pop
	stddev_samp sum var_pop var_samp variance st_collect

	approx_count_distinct approx_percentile
`)

// SQLite's (pragma_function_list, types a and w) and its optional percentile extension. min and max also
// have scalar forms with several arguments; treating those as aggregates is the safe mistake.
var sqliteAggregates = words(`
	avg count group_concat json_group_array json_group_object jsonb_group_array jsonb_group_object max min
	string_agg sum total geopoly_group_bbox median percentile percentile_cont percentile_disc
`)

// Functions every family has, none of which is an aggregate anywhere.
const commonScalars = `
	abs acos asin atan atan2 cast ceil ceiling char_length coalesce concat concat_ws cos current_date current_time
	current_timestamp degrees exp floor hex instr length ln log log10 lower ltrim mod nullif pi power radians
	random replace round rtrim sign sin sqrt substr substring tan trim upper
`

// Those of PostgreSQL's scalar names that return a set of rows (pg_proc.proretset): no aggregates, but one call
// can multiply the rows of a SELECT list.
const pgSetReturning = `
	generate_series generate_subscripts regexp_matches regexp_split_to_table string_to_table unnest

	json_array_elements json_array_elements_text json_each json_each_text json_object_keys
	json_populate_recordset json_to_recordset jsonb_array_elements jsonb_array_elements_text jsonb_each
	jsonb_each_text jsonb_object_keys jsonb_path_query jsonb_populate_recordset jsonb_to_recordset
`

var setReturning = words(pgSetReturning)

var pgScalars = words(commonScalars, pgSetReturning, `
	acosd acosh asind asinh atan2d atand atanh cbrt cosd cosh cot cotd div erf erfc factorial gamma gcd lcm
	lgamma min_scale random_normal scale setseed sind sinh tand tanh trim_scale trunc width_bucket greatest least

	ascii bit_length btrim casefold character_length chr convert convert_from convert_to crc32 crc32c decode
	encode format initcap left lpad md5 normalize octet_length overlay parse_ident position quote_ident
	quote_literal quote_nullable regexp_count regexp_instr regexp_like regexp_match
	regexp_replace regexp_split_to_array regexp_substr repeat reverse right rpad sha224
	sha256 sha384 sha512 split_part starts_with string_to_array strpos to_ascii to_bin to_hex
	to_oct translate unistr get_bit get_byte set_bit set_byte bit_count

	to_char to_date to_number to_timestamp

	age clock_timestamp date_add date_bin date_part date_subtract date_trunc extract isfinite justify_days
	justify_hours justify_interval localtime localtimestamp make_date make_interval make_time make_timestamp
	make_timestamptz now statement_timestamp timeofday timezone transaction_timestamp

	num_nonnulls num_nulls

	array_to_json json json_array json_array_length
	json_build_array json_build_object json_exists json_extract_path
	json_extract_path_text json_object json_populate_record json_query
	json_scalar json_serialize json_strip_nulls json_to_record json_typeof json_value
	jsonb_array_length jsonb_build_array jsonb_build_object
	jsonb_extract_path jsonb_extract_path_text jsonb_insert jsonb_object
	jsonb_path_exists jsonb_path_match jsonb_path_query_array
	jsonb_path_query_first jsonb_populate_record jsonb_pretty jsonb_set
	jsonb_set_lax jsonb_strip_nulls jsonb_to_record jsonb_typeof row_to_json to_json
	to_jsonb

	array_append array_cat array_dims array_fill array_length array_lower array_ndims array_position
	array_positions array_prepend array_remove array_replace array_reverse array_sample array_shuffle
	array_sort array_to_string array_upper cardinality trim_array

	daterange int4range int8range isempty lower_inc lower_inf numrange range_merge tsrange tstzrange upper_inc
	upper_inf multirange

	numnode phraseto_tsquery plainto_tsquery querytree setweight strip to_tsquery to_tsvector ts_headline
	ts_lexize ts_rank ts_rank_cd websearch_to_tsquery

	gen_random_uuid uuid_extract_timestamp uuid_extract_version uuidv4 uuidv7 unique_rowid

	currval nextval lastval setval current_database current_schema current_setting current_user session_user
	set_config pg_column_size pg_typeof version txid_current pg_current_xact_id hashtext hashtextextended
	pg_advisory_lock pg_advisory_xact_lock pg_try_advisory_lock pg_try_advisory_xact_lock pg_advisory_unlock
	enum_first enum_last enum_range

	xmlattributes xmlcomment xmlconcat xmlelement xmlexists xmlforest xmlparse xmlpi xmlroot xmlserialize xpath

	broadcast family host hostmask masklen netmask network set_masklen

	bool date float4 float8 int2 int4 int8 interval numeric text timestamp timestamptz varchar
`)

var myScalars = words(commonScalars, `
	conv cot crc32 log2 pow rand truncate greatest least if ifnull isnull interval strcmp nvl nvl2

	ascii bin bit_length char character_length elt export_set field find_in_set format from_base64 insert lcase
	left load_file locate lpad make_set mid oct octet_length ord position quote regexp_instr regexp_like
	regexp_replace regexp_substr repeat reverse right rpad soundex space substring_index to_base64 ucase unhex
	weight_string natural_sort_key sformat to_char chr lengthb

	adddate addtime add_months convert_tz curdate curtime date date_add date_format date_sub datediff day
	dayname dayofmonth dayofweek dayofyear extract from_days from_unixtime get_format hour last_day localtime
	localtimestamp makedate maketime microsecond minute month monthname now period_add period_diff quarter
	sec_to_time second str_to_date subdate subtime sysdate time time_format time_to_sec timediff timestamp
	timestampadd timestampdiff to_days to_seconds unix_timestamp utc_date utc_time utc_timestamp week weekday
	weekofyear year yearweek

	convert binary

	json_array json_array_append json_array_insert json_compact json_contains json_contains_path json_depth
	json_detailed json_equals json_exists json_extract json_insert json_keys json_length json_loose json_merge
	json_merge_patch json_merge_preserve json_normalize json_object json_overlaps json_pretty json_query
	json_quote json_remove json_replace json_schema_valid json_search json_set json_storage_free
	json_storage_size json_table json_type json_unquote json_valid json_value column_create column_get

	aes_decrypt aes_encrypt compress uncompress md5 random_bytes sha sha1 sha2 uuid uuid_short uuid_to_bin
	bin_to_uuid is_uuid sys_guid

	benchmark charset coercibility collation connection_id current_user database default found_rows
	last_insert_id name_const row_count schema session_user sleep system_user user version any_value values
	nextval lastval setval

	inet6_aton inet6_ntoa inet_aton inet_ntoa is_ipv4 is_ipv6

	match point st_astext st_aswkt st_contains st_distance st_distance_sphere st_geomfromtext st_within
	st_x st_y

	string_to_vector vector_to_string vec_distance_cosine vec_distance_euclidean vec_fromtext vec_totext
`)

// SQLite's (pragma_function_list, type s) without min and max, operators and the internals of extensions.
var sqliteScalars = words(commonScalars, `
	acosh asinh atanh changes char cosh date datetime format glob if ifnull iif json json_array
	json_array_insert json_array_length json_each json_error_position json_extract json_insert json_object
	json_patch json_pretty json_quote json_remove json_replace json_set json_tree json_type json_valid jsonb
	jsonb_array jsonb_array_insert jsonb_extract jsonb_insert jsonb_object jsonb_patch jsonb_remove
	jsonb_replace jsonb_set julianday last_insert_rowid like likelihood likely load_extension log2 match
	octet_length pow printf quote randomblob sinh soundex sqlite_compileoption_get sqlite_compileoption_used
	sqlite_offset sqlite_source_id sqlite_version strftime subtype tanh time timediff total_changes trunc
	typeof unhex unicode unistr unistr_quote unixepoch unlikely zeroblob generate_series highlight snippet bm25
`)

func sets(dialect string) (aggregates, scalars set) {
	switch dialect {
	case "mysql", "mariadb":
		return myAggregates, myScalars
	case "sqlite":
		return sqliteAggregates, sqliteScalars
	}
	return pgAggregates, pgScalars
}

// IsAggregate reports whether name is a built-in aggregate function of the dialect.
func IsAggregate(dialect, name string) bool {
	a, _ := sets(dialect)
	return a[name]
}

// IsScalar reports whether name is known not to be an aggregate function of the dialect.
func IsScalar(dialect, name string) bool {
	_, s := sets(dialect)
	return s[name]
}

// ReturnsSet reports whether PostgreSQL's built-in function name returns a set of rows; the other dialects have
// no such function that an expression can call.
func ReturnsSet(name string) bool { return setReturning[name] }

// Aggregates lists the built-in aggregate functions known for the dialect, sorted.
func Aggregates(dialect string) []string {
	a, _ := sets(dialect)
	return sorted(a)
}

// Scalars lists the functions known not to be aggregates in the dialect, sorted.
func Scalars(dialect string) []string {
	_, s := sets(dialect)
	return sorted(s)
}

func sorted(s set) []string {
	out := make([]string, 0, len(s))
	for w := range s {
		out = append(out, w)
	}
	slices.Sort(out)
	return out
}
