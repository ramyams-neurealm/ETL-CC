@
{18|Type|XXGrepository|Primary_Name|XXGgraph|_ab_object_schema|0|_ab_semantic_schema|11|schema_version|34|root_id|0|ent_count|78|rel_count|96|}
{2010600005|XXGgraph|1|0|1|0|{|retail_sales_enterprise|developer|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|AI_DB|/opt/abinitio/db|3|2|$|@{0|}}
{30001002|XXparameter|AI_SERIAL|/data/serial|3|2|$|@{0|}}
{30001002|XXparameter|MIN_QTY|1|3|2|$|@{0|}}
}}@0|}}
{2010505005|XXGtvertex|2|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.sales_txn|3|3|c|@{0|}}
{30001002|XXparameter|select_sql|SELECT txn_id, store_id, customer_id, product_id, txn_date, quantity, unit_price, discount_pct, channel FROM public.sales_txn|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) txn_id;
  decimal(18) store_id;
  decimal(18) customer_id;
  decimal(18) product_id;
  date("YYYY-MM-DD")("\t") txn_date;
  decimal(9) quantity;
  decimal(18,2) unit_price;
  decimal(5,2) discount_pct;
  string(",") channel;
end
|3|1|l|@{0|}}
}}@0|@200000|100000|0|0|0|0|2|Input_Sales|Ab Initio Software|}
{2010505005|XXGtvertex|3|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.customer|3|3|c|@{0|}}
{30001002|XXparameter|select_sql|SELECT customer_id, customer_name, segment, country FROM public.customer|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) customer_id;
  string(",") customer_name;
  string(",") segment;
  string(",") country;
end
|3|1|l|@{0|}}
}}@0|@300000|100000|0|0|0|0|2|Input_Customers|Ab Initio Software|}
{2010505005|XXGtvertex|4|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_File.mdc|3|2|$|@{0|}}
{30001002|XXparameter|URL|file:$AI_SERIAL/products.dat|3|2|f$|@{0|}}
{30001002|XXparameter|Layout|$AI_SERIAL|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) product_id;
  string(",") product_name;
  string(",") category;
  decimal(18,2) cost_price;
end
|3|1|l|@{0|}}
}}@0|@400000|100000|0|0|0|0|2|Input_Products|Ab Initio Software|}
{2010505005|XXGtvertex|5|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_File.mdc|3|2|$|@{0|}}
{30001002|XXparameter|URL|file:$AI_SERIAL/stores.dat|3|2|f$|@{0|}}
{30001002|XXparameter|Layout|$AI_SERIAL|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) store_id;
  string(",") store_name;
  string(",") region;
end
|3|1|l|@{0|}}
}}@0|@500000|100000|0|0|0|0|2|Input_Stores|Ab Initio Software|}
{2010505005|XXGtvertex|6|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Flow/Replicate.mdc|3|2|$|@{0|}}
}}@0|@600000|100000|0|0|0|0|2|Replicate_Raw_Sales|Ab Initio Software|}
{2010505005|XXGtvertex|7|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Filter_by_Expression.mdc|3|2|$|@{0|}}
{30001002|XXparameter|select_expr|quantity >= ${MIN_QTY} && unit_price > 0|3|2|$|@{0|}}
}}@0|@700000|100000|0|0|0|0|2|Filter_Valid_Sales|Ab Initio Software|}
{2010505005|XXGtvertex|8|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Filter_by_Expression.mdc|3|2|$|@{0|}}
{30001002|XXparameter|select_expr|!(quantity >= ${MIN_QTY} && unit_price > 0)|3|2|$|@{0|}}
}}@0|@800000|100000|0|0|0|0|2|Filter_Invalid_Sales|Ab Initio Software|}
{2010505005|XXGtvertex|9|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Sort/Sort.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|txn_id|3|2|$|@{0|}}
}}@0|@900000|100000|0|0|0|0|2|Sort_By_Txn|Ab Initio Software|}
{2010505005|XXGtvertex|10|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Dedup_Sorted.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|txn_id|3|2|$|@{0|}}
{30001002|XXparameter|keep|last|3|2|$|@{0|}}
}}@0|@1000000|100000|0|0|0|0|2|Dedup_Txn|Ab Initio Software|}
{2010505005|XXGtvertex|11|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Reformat.mdc|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: reformat(in) =
begin
  out.txn_id :: in.txn_id;
  out.store_id :: in.store_id;
  out.customer_id :: in.customer_id;
  out.product_id :: in.product_id;
  out.txn_year :: date_year(in.txn_date);
  out.txn_month :: date_month(in.txn_date);
  out.quantity :: in.quantity;
  out.gross_amount :: in.quantity * in.unit_price;
  out.discount_amount :: in.quantity * in.unit_price * in.discount_pct / 100;
  out.net_amount :: in.quantity * in.unit_price * (100 - in.discount_pct) / 100;
  out.channel_group :: string_upcase(in.channel);
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) txn_id;
  decimal(18) store_id;
  decimal(18) customer_id;
  decimal(18) product_id;
  decimal(4) txn_year;
  decimal(2) txn_month;
  decimal(9) quantity;
  decimal(18,2) gross_amount;
  decimal(18,2) discount_amount;
  decimal(18,2) net_amount;
  string(",") channel_group;
end
|3|1|l|@{0|}}
}}@0|@1100000|100000|0|0|0|0|2|Reformat_Sales|Ab Initio Software|}
{2010505005|XXGtvertex|12|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Flow/Replicate.mdc|3|2|$|@{0|}}
}}@0|@1200000|100000|0|0|0|0|2|Replicate_Sales|Ab Initio Software|}
{2010505005|XXGtvertex|13|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Join.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|customer_id|3|2|$|@{0|}}
{30001002|XXparameter|join_type|inner|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: join(in0, in1) =
begin
  out.txn_id :: in0.txn_id;
  out.store_id :: in0.store_id;
  out.customer_id :: in0.customer_id;
  out.product_id :: in0.product_id;
  out.txn_year :: in0.txn_year;
  out.txn_month :: in0.txn_month;
  out.quantity :: in0.quantity;
  out.gross_amount :: in0.gross_amount;
  out.discount_amount :: in0.discount_amount;
  out.net_amount :: in0.net_amount;
  out.channel_group :: in0.channel_group;
  out.customer_name :: in1.customer_name;
  out.segment :: in1.segment;
  out.country :: in1.country;
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) txn_id;
  decimal(18) store_id;
  decimal(18) customer_id;
  decimal(18) product_id;
  decimal(4) txn_year;
  decimal(2) txn_month;
  decimal(9) quantity;
  decimal(18,2) gross_amount;
  decimal(18,2) discount_amount;
  decimal(18,2) net_amount;
  string(",") channel_group;
  string(",") customer_name;
  string(",") segment;
  string(",") country;
end
|3|1|l|@{0|}}
}}@0|@1300000|100000|0|0|0|0|2|Join_Sales_Customer|Ab Initio Software|}
{2010505005|XXGtvertex|14|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Join.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|product_id|3|2|$|@{0|}}
{30001002|XXparameter|join_type|inner|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: join(in0, in1) =
begin
  out.txn_id :: in0.txn_id;
  out.store_id :: in0.store_id;
  out.customer_id :: in0.customer_id;
  out.product_id :: in0.product_id;
  out.txn_year :: in0.txn_year;
  out.txn_month :: in0.txn_month;
  out.quantity :: in0.quantity;
  out.gross_amount :: in0.gross_amount;
  out.discount_amount :: in0.discount_amount;
  out.net_amount :: in0.net_amount;
  out.channel_group :: in0.channel_group;
  out.customer_name :: in0.customer_name;
  out.segment :: in0.segment;
  out.country :: in0.country;
  out.product_name :: in1.product_name;
  out.category :: in1.category;
  out.cost_price :: in1.cost_price;
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) txn_id;
  decimal(18) store_id;
  decimal(18) customer_id;
  decimal(18) product_id;
  decimal(4) txn_year;
  decimal(2) txn_month;
  decimal(9) quantity;
  decimal(18,2) gross_amount;
  decimal(18,2) discount_amount;
  decimal(18,2) net_amount;
  string(",") channel_group;
  string(",") customer_name;
  string(",") segment;
  string(",") country;
  string(",") product_name;
  string(",") category;
  decimal(18,2) cost_price;
end
|3|1|l|@{0|}}
}}@0|@1400000|100000|0|0|0|0|2|Join_Sales_Product|Ab Initio Software|}
{2010505005|XXGtvertex|15|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Reformat.mdc|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: reformat(in) =
begin
  out.customer_id :: in.customer_id;
  out.product_id :: in.product_id;
  out.category :: in.category;
  out.segment :: in.segment;
  out.quantity :: in.quantity;
  out.net_amount :: in.net_amount;
  out.margin_amount :: in.net_amount - in.quantity * in.cost_price;
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) customer_id;
  decimal(18) product_id;
  string(",") category;
  string(",") segment;
  decimal(9) quantity;
  decimal(18,2) net_amount;
  decimal(18,2) margin_amount;
end
|3|1|l|@{0|}}
}}@0|@1500000|100000|0|0|0|0|2|Reformat_Margin|Ab Initio Software|}
{2010505005|XXGtvertex|16|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Rollup.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|customer_id, product_id|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: rollup(in) =
begin
  out.customer_id :: in.customer_id;
  out.product_id :: in.product_id;
  out.category :: min(in.category);
  out.segment :: min(in.segment);
  out.total_quantity :: sum(in.quantity);
  out.total_net_amount :: sum(in.net_amount);
  out.total_margin :: sum(in.margin_amount);
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) customer_id;
  decimal(18) product_id;
  string(",") category;
  string(",") segment;
  decimal(9) total_quantity;
  decimal(18,2) total_net_amount;
  decimal(18,2) total_margin;
end
|3|1|l|@{0|}}
}}@0|@1600000|100000|0|0|0|0|2|Rollup_Customer_Product|Ab Initio Software|}
{2010503005|XXGfvertex|17|0|33|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Output_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.customer_product_margin|3|3|c|@{0|}}
{30001002|XXparameter|write_metadata|
record
  decimal(18) customer_id;
  decimal(18) product_id;
  string(",") category;
  string(",") segment;
  decimal(9) total_quantity;
  decimal(18,2) total_net_amount;
  decimal(18,2) total_margin;
end
|3|1|l|@{0|}}
}}@0|@1700000|100000|0|0|0|0|4|Output_Customer_Product_Margin|Ab Initio Software|}
{2010505005|XXGtvertex|18|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Join.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|store_id|3|2|$|@{0|}}
{30001002|XXparameter|join_type|inner|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: join(in0, in1) =
begin
  out.txn_id :: in0.txn_id;
  out.store_id :: in0.store_id;
  out.customer_id :: in0.customer_id;
  out.product_id :: in0.product_id;
  out.txn_year :: in0.txn_year;
  out.txn_month :: in0.txn_month;
  out.quantity :: in0.quantity;
  out.gross_amount :: in0.gross_amount;
  out.discount_amount :: in0.discount_amount;
  out.net_amount :: in0.net_amount;
  out.channel_group :: in0.channel_group;
  out.store_name :: in1.store_name;
  out.region :: in1.region;
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) txn_id;
  decimal(18) store_id;
  decimal(18) customer_id;
  decimal(18) product_id;
  decimal(4) txn_year;
  decimal(2) txn_month;
  decimal(9) quantity;
  decimal(18,2) gross_amount;
  decimal(18,2) discount_amount;
  decimal(18,2) net_amount;
  string(",") channel_group;
  string(",") store_name;
  string(",") region;
end
|3|1|l|@{0|}}
}}@0|@1800000|100000|0|0|0|0|2|Join_Sales_Store|Ab Initio Software|}
{2010505005|XXGtvertex|19|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Rollup.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|store_id, txn_year, txn_month|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: rollup(in) =
begin
  out.store_id :: in.store_id;
  out.txn_year :: in.txn_year;
  out.txn_month :: in.txn_month;
  out.store_name :: min(in.store_name);
  out.region :: min(in.region);
  out.txn_count :: count(in);
  out.total_net_amount :: sum(in.net_amount);
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) store_id;
  decimal(4) txn_year;
  decimal(2) txn_month;
  string(",") store_name;
  string(",") region;
  decimal(9) txn_count;
  decimal(18,2) total_net_amount;
end
|3|1|l|@{0|}}
}}@0|@1900000|100000|0|0|0|0|2|Rollup_Store_Month|Ab Initio Software|}
{2010503005|XXGfvertex|20|0|33|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Output_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.store_monthly_sales|3|3|c|@{0|}}
{30001002|XXparameter|write_metadata|
record
  decimal(18) store_id;
  decimal(4) txn_year;
  decimal(2) txn_month;
  string(",") store_name;
  string(",") region;
  decimal(9) txn_count;
  decimal(18,2) total_net_amount;
end
|3|1|l|@{0|}}
}}@0|@2000000|100000|0|0|0|0|4|Output_Store_Monthly_Sales|Ab Initio Software|}
{2010503005|XXGfvertex|21|0|33|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Output_File.mdc|3|2|$|@{0|}}
{30001002|XXparameter|URL|file:$AI_SERIAL/rejected_sales.dat|3|2|f$|@{0|}}
{30001002|XXparameter|Layout|$AI_SERIAL|3|2|$|@{0|}}
{30001002|XXparameter|write_metadata|
record
  decimal(18) txn_id;
  decimal(18) store_id;
  decimal(18) customer_id;
  decimal(18) product_id;
  date("YYYY-MM-DD")("\t") txn_date;
  decimal(9) quantity;
  decimal(18,2) unit_price;
  decimal(5,2) discount_pct;
  string(",") channel;
end
|3|1|l|@{0|}}
}}@0|@2100000|100000|0|0|0|0|4|Output_Rejected_Sales|Ab Initio Software|}
{2010300001|XXGport|22|0|15|0|{|out|out|2|}}
{2010300001|XXGport|23|0|15|0|{|in|in|6|}}
{2010300001|XXGport|25|0|15|0|{|out|out|6|}}
{2010300001|XXGport|26|0|15|0|{|in|in|7|}}
{2010300001|XXGport|28|0|15|0|{|out|out|6|}}
{2010300001|XXGport|29|0|15|0|{|in|in|8|}}
{2010300001|XXGport|31|0|15|0|{|out|out|8|}}
{2010300001|XXGport|32|0|15|0|{|in|in|21|}}
{2010300001|XXGport|34|0|15|0|{|out|out|7|}}
{2010300001|XXGport|35|0|15|0|{|in|in|9|}}
{2010300001|XXGport|37|0|15|0|{|out|out|9|}}
{2010300001|XXGport|38|0|15|0|{|in|in|10|}}
{2010300001|XXGport|40|0|15|0|{|out|out|10|}}
{2010300001|XXGport|41|0|15|0|{|in|in|11|}}
{2010300001|XXGport|43|0|15|0|{|out|out|11|}}
{2010300001|XXGport|44|0|15|0|{|in|in|12|}}
{2010300001|XXGport|46|0|15|0|{|out|out|12|}}
{2010300001|XXGport|47|0|15|0|{|in|in|13|}}
{2010300001|XXGport|49|0|15|0|{|out|out|3|}}
{2010300001|XXGport|50|0|15|0|{|in|in|13|}}
{2010300001|XXGport|52|0|15|0|{|out|out|13|}}
{2010300001|XXGport|53|0|15|0|{|in|in|14|}}
{2010300001|XXGport|55|0|15|0|{|out|out|4|}}
{2010300001|XXGport|56|0|15|0|{|in|in|14|}}
{2010300001|XXGport|58|0|15|0|{|out|out|14|}}
{2010300001|XXGport|59|0|15|0|{|in|in|15|}}
{2010300001|XXGport|61|0|15|0|{|out|out|15|}}
{2010300001|XXGport|62|0|15|0|{|in|in|16|}}
{2010300001|XXGport|64|0|15|0|{|out|out|16|}}
{2010300001|XXGport|65|0|15|0|{|in|in|17|}}
{2010300001|XXGport|67|0|15|0|{|out|out|12|}}
{2010300001|XXGport|68|0|15|0|{|in|in|18|}}
{2010300001|XXGport|70|0|15|0|{|out|out|5|}}
{2010300001|XXGport|71|0|15|0|{|in|in|18|}}
{2010300001|XXGport|73|0|15|0|{|out|out|18|}}
{2010300001|XXGport|74|0|15|0|{|in|in|19|}}
{2010300001|XXGport|76|0|15|0|{|out|out|19|}}
{2010300001|XXGport|77|0|15|0|{|in|in|20|}}
{2010210004|XXGflow|24|0|9|0|{@{}@0|.5|.5|{0|}22|23|flow_Input_Sales_to_Replicate_Raw_Sales|}}
{2010210004|XXGflow|27|0|9|0|{@{}@0|.5|.5|{0|}25|26|flow_Replicate_Raw_Sales_to_Filter_Valid_Sales|}}
{2010210004|XXGflow|30|0|9|0|{@{}@0|.5|.5|{0|}28|29|flow_Replicate_Raw_Sales_to_Filter_Invalid_Sales|}}
{2010210004|XXGflow|33|0|9|0|{@{}@0|.5|.5|{0|}31|32|flow_Filter_Invalid_Sales_to_Output_Rejected_Sales|}}
{2010210004|XXGflow|36|0|9|0|{@{}@0|.5|.5|{0|}34|35|flow_Filter_Valid_Sales_to_Sort_By_Txn|}}
{2010210004|XXGflow|39|0|9|0|{@{}@0|.5|.5|{0|}37|38|flow_Sort_By_Txn_to_Dedup_Txn|}}
{2010210004|XXGflow|42|0|9|0|{@{}@0|.5|.5|{0|}40|41|flow_Dedup_Txn_to_Reformat_Sales|}}
{2010210004|XXGflow|45|0|9|0|{@{}@0|.5|.5|{0|}43|44|flow_Reformat_Sales_to_Replicate_Sales|}}
{2010210004|XXGflow|48|0|9|0|{@{}@0|.5|.5|{0|}46|47|flow_Replicate_Sales_to_Join_Sales_Customer|}}
{2010210004|XXGflow|51|0|9|0|{@{}@0|.5|.5|{0|}49|50|flow_Input_Customers_to_Join_Sales_Customer|}}
{2010210004|XXGflow|54|0|9|0|{@{}@0|.5|.5|{0|}52|53|flow_Join_Sales_Customer_to_Join_Sales_Product|}}
{2010210004|XXGflow|57|0|9|0|{@{}@0|.5|.5|{0|}55|56|flow_Input_Products_to_Join_Sales_Product|}}
{2010210004|XXGflow|60|0|9|0|{@{}@0|.5|.5|{0|}58|59|flow_Join_Sales_Product_to_Reformat_Margin|}}
{2010210004|XXGflow|63|0|9|0|{@{}@0|.5|.5|{0|}61|62|flow_Reformat_Margin_to_Rollup_Customer_Product|}}
{2010210004|XXGflow|66|0|9|0|{@{}@0|.5|.5|{0|}64|65|flow_Rollup_Customer_Product_to_Output_Customer_Product_Margin|}}
{2010210004|XXGflow|69|0|9|0|{@{}@0|.5|.5|{0|}67|68|flow_Replicate_Sales_to_Join_Sales_Store|}}
{2010210004|XXGflow|72|0|9|0|{@{}@0|.5|.5|{0|}70|71|flow_Input_Stores_to_Join_Sales_Store|}}
{2010210004|XXGflow|75|0|9|0|{@{}@0|.5|.5|{0|}73|74|flow_Join_Sales_Store_to_Rollup_Store_Month|}}
{2010210004|XXGflow|78|0|9|0|{@{}@0|.5|.5|{0|}76|77|flow_Rollup_Store_Month_to_Output_Store_Monthly_Sales|}}
{30101001|XXGrel|1|2|contains|}
{30101001|XXGrel|1|3|contains|}
{30101001|XXGrel|1|4|contains|}
{30101001|XXGrel|1|5|contains|}
{30101001|XXGrel|1|6|contains|}
{30101001|XXGrel|1|7|contains|}
{30101001|XXGrel|1|8|contains|}
{30101001|XXGrel|1|9|contains|}
{30101001|XXGrel|1|10|contains|}
{30101001|XXGrel|1|11|contains|}
{30101001|XXGrel|1|12|contains|}
{30101001|XXGrel|1|13|contains|}
{30101001|XXGrel|1|14|contains|}
{30101001|XXGrel|1|15|contains|}
{30101001|XXGrel|1|16|contains|}
{30101001|XXGrel|1|17|contains|}
{30101001|XXGrel|1|18|contains|}
{30101001|XXGrel|1|19|contains|}
{30101001|XXGrel|1|20|contains|}
{30101001|XXGrel|1|21|contains|}
{30101001|XXGrel|2|22|has_port|}
{30101001|XXGrel|6|23|has_port|}
{30101001|XXGrel|22|24|flow_source|}
{30101001|XXGrel|24|23|flow_target|}
{30101001|XXGrel|6|25|has_port|}
{30101001|XXGrel|7|26|has_port|}
{30101001|XXGrel|25|27|flow_source|}
{30101001|XXGrel|27|26|flow_target|}
{30101001|XXGrel|6|28|has_port|}
{30101001|XXGrel|8|29|has_port|}
{30101001|XXGrel|28|30|flow_source|}
{30101001|XXGrel|30|29|flow_target|}
{30101001|XXGrel|8|31|has_port|}
{30101001|XXGrel|21|32|has_port|}
{30101001|XXGrel|31|33|flow_source|}
{30101001|XXGrel|33|32|flow_target|}
{30101001|XXGrel|7|34|has_port|}
{30101001|XXGrel|9|35|has_port|}
{30101001|XXGrel|34|36|flow_source|}
{30101001|XXGrel|36|35|flow_target|}
{30101001|XXGrel|9|37|has_port|}
{30101001|XXGrel|10|38|has_port|}
{30101001|XXGrel|37|39|flow_source|}
{30101001|XXGrel|39|38|flow_target|}
{30101001|XXGrel|10|40|has_port|}
{30101001|XXGrel|11|41|has_port|}
{30101001|XXGrel|40|42|flow_source|}
{30101001|XXGrel|42|41|flow_target|}
{30101001|XXGrel|11|43|has_port|}
{30101001|XXGrel|12|44|has_port|}
{30101001|XXGrel|43|45|flow_source|}
{30101001|XXGrel|45|44|flow_target|}
{30101001|XXGrel|12|46|has_port|}
{30101001|XXGrel|13|47|has_port|}
{30101001|XXGrel|46|48|flow_source|}
{30101001|XXGrel|48|47|flow_target|}
{30101001|XXGrel|3|49|has_port|}
{30101001|XXGrel|13|50|has_port|}
{30101001|XXGrel|49|51|flow_source|}
{30101001|XXGrel|51|50|flow_target|}
{30101001|XXGrel|13|52|has_port|}
{30101001|XXGrel|14|53|has_port|}
{30101001|XXGrel|52|54|flow_source|}
{30101001|XXGrel|54|53|flow_target|}
{30101001|XXGrel|4|55|has_port|}
{30101001|XXGrel|14|56|has_port|}
{30101001|XXGrel|55|57|flow_source|}
{30101001|XXGrel|57|56|flow_target|}
{30101001|XXGrel|14|58|has_port|}
{30101001|XXGrel|15|59|has_port|}
{30101001|XXGrel|58|60|flow_source|}
{30101001|XXGrel|60|59|flow_target|}
{30101001|XXGrel|15|61|has_port|}
{30101001|XXGrel|16|62|has_port|}
{30101001|XXGrel|61|63|flow_source|}
{30101001|XXGrel|63|62|flow_target|}
{30101001|XXGrel|16|64|has_port|}
{30101001|XXGrel|17|65|has_port|}
{30101001|XXGrel|64|66|flow_source|}
{30101001|XXGrel|66|65|flow_target|}
{30101001|XXGrel|12|67|has_port|}
{30101001|XXGrel|18|68|has_port|}
{30101001|XXGrel|67|69|flow_source|}
{30101001|XXGrel|69|68|flow_target|}
{30101001|XXGrel|5|70|has_port|}
{30101001|XXGrel|18|71|has_port|}
{30101001|XXGrel|70|72|flow_source|}
{30101001|XXGrel|72|71|flow_target|}
{30101001|XXGrel|18|73|has_port|}
{30101001|XXGrel|19|74|has_port|}
{30101001|XXGrel|73|75|flow_source|}
{30101001|XXGrel|75|74|flow_target|}
{30101001|XXGrel|19|76|has_port|}
{30101001|XXGrel|20|77|has_port|}
{30101001|XXGrel|76|78|flow_source|}
{30101001|XXGrel|78|77|flow_target|}
