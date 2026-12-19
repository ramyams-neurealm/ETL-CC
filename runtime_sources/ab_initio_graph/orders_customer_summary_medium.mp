@
{18|Type|XXGrepository|Primary_Name|XXGgraph|_ab_object_schema|0|_ab_semantic_schema|11|schema_version|34|root_id|0|ent_count|30|rel_count|36|}
{2010600005|XXGgraph|1|0|1|0|{|orders_customer_summary|developer|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|AI_DB|/opt/abinitio/db|3|2|$|@{0|}}
{30001002|XXparameter|AI_SERIAL|/data/serial|3|2|$|@{0|}}
{30001002|XXparameter|MIN_ORDER_AMOUNT|100|3|2|$|@{0|}}
}}@0|}}
{2010505005|XXGtvertex|2|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.orders|3|3|c|@{0|}}
{30001002|XXparameter|select_sql|SELECT order_id, customer_id, order_date, status, order_amount FROM public.orders|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) order_id;
  decimal(18) customer_id;
  date("YYYY-MM-DD")("\t") order_date;
  string(",") status;
  decimal(18,2) order_amount;
end
|3|1|l|@{0|}}
}}@0|@200000|100000|0|0|0|0|2|Input_Orders|Ab Initio Software|}
{2010505005|XXGtvertex|3|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_File.mdc|3|2|$|@{0|}}
{30001002|XXparameter|URL|file:$AI_SERIAL/customers.dat|3|2|f$|@{0|}}
{30001002|XXparameter|Layout|$AI_SERIAL|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) customer_id;
  string(",") customer_name;
  string(",") country;
end
|3|1|l|@{0|}}
}}@0|@300000|100000|0|0|0|0|2|Input_Customers|Ab Initio Software|}
{2010505005|XXGtvertex|4|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Filter_by_Expression.mdc|3|2|$|@{0|}}
{30001002|XXparameter|select_expr|status == "COMPLETE" && order_amount >= ${MIN_ORDER_AMOUNT}|3|2|$|@{0|}}
}}@0|@400000|100000|0|0|0|0|2|Filter_Completed_Orders|Ab Initio Software|}
{2010505005|XXGtvertex|5|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Reformat.mdc|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: reformat(in) =
begin
  out.order_id :: in.order_id;
  out.customer_id :: in.customer_id;
  out.order_year :: date_year(in.order_date);
  out.order_amount :: in.order_amount;
  out.tax_amount :: in.order_amount * 18 / 100;
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) order_id;
  decimal(18) customer_id;
  decimal(4) order_year;
  decimal(18,2) order_amount;
  decimal(18,2) tax_amount;
end
|3|1|l|@{0|}}
}}@0|@500000|100000|0|0|0|0|2|Reformat_Orders|Ab Initio Software|}
{2010505005|XXGtvertex|6|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Join.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|customer_id|3|2|$|@{0|}}
{30001002|XXparameter|join_type|inner|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: join(in0, in1) =
begin
  out.order_id :: in0.order_id;
  out.customer_id :: in0.customer_id;
  out.order_year :: in0.order_year;
  out.order_amount :: in0.order_amount;
  out.tax_amount :: in0.tax_amount;
  out.customer_name :: in1.customer_name;
  out.country :: in1.country;
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) order_id;
  decimal(18) customer_id;
  decimal(4) order_year;
  decimal(18,2) order_amount;
  decimal(18,2) tax_amount;
  string(",") customer_name;
  string(",") country;
end
|3|1|l|@{0|}}
}}@0|@600000|100000|0|0|0|0|2|Join_Orders_Customers|Ab Initio Software|}
{2010505005|XXGtvertex|7|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Rollup.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|customer_id, order_year|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: rollup(in) =
begin
  out.customer_id :: in.customer_id;
  out.order_year :: in.order_year;
  out.customer_name :: min(in.customer_name);
  out.country :: min(in.country);
  out.order_count :: count(in);
  out.total_amount :: sum(in.order_amount);
  out.total_tax :: sum(in.tax_amount);
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) customer_id;
  decimal(4) order_year;
  string(",") customer_name;
  string(",") country;
  decimal(9) order_count;
  decimal(18,2) total_amount;
  decimal(18,2) total_tax;
end
|3|1|l|@{0|}}
}}@0|@700000|100000|0|0|0|0|2|Rollup_Customer_Year|Ab Initio Software|}
{2010505005|XXGtvertex|8|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Sort/Sort.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|customer_id, order_year|3|2|$|@{0|}}
}}@0|@800000|100000|0|0|0|0|2|Sort_By_Customer|Ab Initio Software|}
{2010503005|XXGfvertex|9|0|33|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Output_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.customer_year_summary|3|3|c|@{0|}}
{30001002|XXparameter|write_metadata|
record
  decimal(18) customer_id;
  decimal(4) order_year;
  string(",") customer_name;
  string(",") country;
  decimal(9) order_count;
  decimal(18,2) total_amount;
  decimal(18,2) total_tax;
end
|3|1|l|@{0|}}
}}@0|@900000|100000|0|0|0|0|4|Output_Customer_Year_Summary|Ab Initio Software|}
{2010300001|XXGport|10|0|15|0|{|out|out|2|}}
{2010300001|XXGport|11|0|15|0|{|in|in|4|}}
{2010300001|XXGport|13|0|15|0|{|out|out|4|}}
{2010300001|XXGport|14|0|15|0|{|in|in|5|}}
{2010300001|XXGport|16|0|15|0|{|out|out|5|}}
{2010300001|XXGport|17|0|15|0|{|in|in|6|}}
{2010300001|XXGport|19|0|15|0|{|out|out|3|}}
{2010300001|XXGport|20|0|15|0|{|in|in|6|}}
{2010300001|XXGport|22|0|15|0|{|out|out|6|}}
{2010300001|XXGport|23|0|15|0|{|in|in|7|}}
{2010300001|XXGport|25|0|15|0|{|out|out|7|}}
{2010300001|XXGport|26|0|15|0|{|in|in|8|}}
{2010300001|XXGport|28|0|15|0|{|out|out|8|}}
{2010300001|XXGport|29|0|15|0|{|in|in|9|}}
{2010210004|XXGflow|12|0|9|0|{@{}@0|.5|.5|{0|}10|11|flow_Input_Orders_to_Filter_Completed_Orders|}}
{2010210004|XXGflow|15|0|9|0|{@{}@0|.5|.5|{0|}13|14|flow_Filter_Completed_Orders_to_Reformat_Orders|}}
{2010210004|XXGflow|18|0|9|0|{@{}@0|.5|.5|{0|}16|17|flow_Reformat_Orders_to_Join_Orders_Customers|}}
{2010210004|XXGflow|21|0|9|0|{@{}@0|.5|.5|{0|}19|20|flow_Input_Customers_to_Join_Orders_Customers|}}
{2010210004|XXGflow|24|0|9|0|{@{}@0|.5|.5|{0|}22|23|flow_Join_Orders_Customers_to_Rollup_Customer_Year|}}
{2010210004|XXGflow|27|0|9|0|{@{}@0|.5|.5|{0|}25|26|flow_Rollup_Customer_Year_to_Sort_By_Customer|}}
{2010210004|XXGflow|30|0|9|0|{@{}@0|.5|.5|{0|}28|29|flow_Sort_By_Customer_to_Output_Customer_Year_Summary|}}
{30101001|XXGrel|1|2|contains|}
{30101001|XXGrel|1|3|contains|}
{30101001|XXGrel|1|4|contains|}
{30101001|XXGrel|1|5|contains|}
{30101001|XXGrel|1|6|contains|}
{30101001|XXGrel|1|7|contains|}
{30101001|XXGrel|1|8|contains|}
{30101001|XXGrel|1|9|contains|}
{30101001|XXGrel|2|10|has_port|}
{30101001|XXGrel|4|11|has_port|}
{30101001|XXGrel|10|12|flow_source|}
{30101001|XXGrel|12|11|flow_target|}
{30101001|XXGrel|4|13|has_port|}
{30101001|XXGrel|5|14|has_port|}
{30101001|XXGrel|13|15|flow_source|}
{30101001|XXGrel|15|14|flow_target|}
{30101001|XXGrel|5|16|has_port|}
{30101001|XXGrel|6|17|has_port|}
{30101001|XXGrel|16|18|flow_source|}
{30101001|XXGrel|18|17|flow_target|}
{30101001|XXGrel|3|19|has_port|}
{30101001|XXGrel|6|20|has_port|}
{30101001|XXGrel|19|21|flow_source|}
{30101001|XXGrel|21|20|flow_target|}
{30101001|XXGrel|6|22|has_port|}
{30101001|XXGrel|7|23|has_port|}
{30101001|XXGrel|22|24|flow_source|}
{30101001|XXGrel|24|23|flow_target|}
{30101001|XXGrel|7|25|has_port|}
{30101001|XXGrel|8|26|has_port|}
{30101001|XXGrel|25|27|flow_source|}
{30101001|XXGrel|27|26|flow_target|}
{30101001|XXGrel|8|28|has_port|}
{30101001|XXGrel|9|29|has_port|}
{30101001|XXGrel|28|30|flow_source|}
{30101001|XXGrel|30|29|flow_target|}
