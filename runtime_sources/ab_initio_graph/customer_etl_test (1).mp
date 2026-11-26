@
{18|Type|XXGrepository|Primary_Name|XXGgraph|_ab_object_schema|0|_ab_semantic_schema|11|schema_version|34|root_id|0|ent_count|16|rel_count|16|}
{2010600005|XXGgraph|1|0|1|0|{|customer_etl_test|developer|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|AI_DB|/opt/abinitio/db|3|2|$|@{0|}}
{30001002|XXparameter|AI_SERIAL|/data/serial|3|2|$|@{0|}}
{30001002|XXparameter|TARGET_COUNTRY|US|3|2|$|@{0|}}
}}@0|}}
{2010505005|XXGtvertex|2|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.customer|3|3|c|@{0|}}
{30001002|XXparameter|select_sql|SELECT customer_id, customer_name, country, signup_date FROM public.customer|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) customer_id;
  string(",") customer_name;
  string(",") country;
  date("YYYY-MM-DD")("\n") signup_date;
end
|3|1|l|@{0|}}
}}@0|@100000|100000|0|0|0|0|2|Input_Customer_Table|Ab Initio Software|}
{2010505005|XXGtvertex|3|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Filter_by_Expression.mdc|3|2|$|@{0|}}
{30001002|XXparameter|select_expr|country == "${TARGET_COUNTRY}"|3|2|$|@{0|}}
}}@0|@300000|100000|0|0|0|0|2|Filter_Active_US|Ab Initio Software|}
{2010505005|XXGtvertex|4|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Reformat.mdc|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: reformat(in) =
begin
  out.customer_id :: in.customer_id;
  out.customer_name_upper :: string_upcase(string_lrtrim(in.customer_name));
  out.country :: in.country;
  out.signup_year :: date_year(in.signup_date);
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) customer_id;
  string(",") customer_name_upper;
  string(",") country;
  decimal("\n") signup_year;
end
|3|1|l|@{0|}}
}}@0|@500000|100000|0|0|0|0|2|Reformat_Customer|Ab Initio Software|}
{2010503005|XXGfvertex|5|0|33|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Output_File.mdc|3|2|$|@{0|}}
{30001002|XXparameter|URL|file:$AI_SERIAL/us_customers_clean.dat|3|2|f$|@{0|}}
{30001002|XXparameter|Layout|$AI_SERIAL|3|2|$|@{0|}}
{30001002|XXparameter|write_metadata|
record
  decimal(18) customer_id;
  string(",") customer_name_upper;
  string(",") country;
  decimal("\n") signup_year;
end
|3|1|l|@{0|}}
}}@0|@700000|100000|0|0|0|0|4|Output_US_Customers|Ab Initio Software|}
{2010300001|XXGport|6|0|15|0|{|read|out|2|}}
{2010300001|XXGport|7|0|15|0|{|in|in|3|}}
{2010300001|XXGport|8|0|15|0|{|select|out|3|}}
{2010300001|XXGport|9|0|15|0|{|in|in|4|}}
{2010300001|XXGport|10|0|15|0|{|out|out|4|}}
{2010300001|XXGport|11|0|15|0|{|write|in|5|}}
{2010210004|XXGflow|12|0|9|0|{@{}@0|.5|.5|{0|}6|7|flow_src_to_filter|}}
{2010210004|XXGflow|13|0|9|0|{@{}@0|.5|.5|{0|}8|9|flow_filter_to_reformat|}}
{2010210004|XXGflow|14|0|9|0|{@{}@0|.5|.5|{0|}10|11|flow_reformat_to_out|}}
{2010110002|XXGconstant|15|0|39|0|{@{}@{1|100001|}}}
{2010110002|XXGconstant|16|0|39|0|{@{}@{1|100002|}}}
{30101001|XXGrel|1|2|contains|}
{30101001|XXGrel|1|3|contains|}
{30101001|XXGrel|1|4|contains|}
{30101001|XXGrel|1|5|contains|}
{30101001|XXGrel|2|6|has_port|}
{30101001|XXGrel|3|7|has_port|}
{30101001|XXGrel|3|8|has_port|}
{30101001|XXGrel|4|9|has_port|}
{30101001|XXGrel|4|10|has_port|}
{30101001|XXGrel|5|11|has_port|}
{30101001|XXGrel|6|12|flow_source|}
{30101001|XXGrel|12|7|flow_target|}
{30101001|XXGrel|8|13|flow_source|}
{30101001|XXGrel|13|9|flow_target|}
{30101001|XXGrel|10|14|flow_source|}
{30101001|XXGrel|14|11|flow_target|}
