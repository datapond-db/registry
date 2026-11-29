# CMS fee long-record dictionary

These are fee schedules, not patient claims or observed utilization. CMS 2010 and 2016 source layouts document the 16/17-field DMEPOS and 9-field PEN schemas. Actual files use tilde delimiters. Original strings, zero padding, spaces and line endings are preserved. A terminal DOS EOF control character, where present, is recorded as source_terminal_marker in the source manifest and appended during verification; reconstructing every record and this marker reproduces the exact uncompressed source SHA256. Fields called original_base_year_fee have era-dependent meanings: for applicable 2016-and-later rural records this can contain a rural amount; it is not automatically a payable amount. The updated fee field, rural indicator, source state/rural suffix and official layout must be read together. No numeric conversion, rural expansion, payment calculation or coverage conclusion is imposed. Revisions, aliases and grid representations overlap and must not be added together.

All columns are VARCHAR; source_edition, source_member, source_row and source_line_ending are technical provenance. Original ZIP archives retain source files and documents.

## text_257a6a8b5aa5_048fae9eee

Edition: DME26-D; member: DMEPOS_OCT.txt; rows: 187514

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_057b00beb8bd_be3ede6086

Edition: DME26-C; member: DMEPOS_JUL.txt; rows: 187143

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_b866d4cd6cb8_90db17dd95

Edition: DME26-B; member: DMEPOS_APR.txt; rows: 187143

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_a646dff868c0_c606f65977

Edition: DME26-A; member: DMEPOS26_JAN.txt; rows: 186295

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_a646dff868c0_dbc00b3425

Edition: DME26-A; member: DMEPEN26_JAN.txt; rows: 2650

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_1c225243ba73_dfb80d880f

Edition: DME25-D; member: DMEPOS25_Oct.txt; rows: 186136

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_b7537e8ae7b2_3827333983

Edition: DME25-C; member: DMEPOS25_JUL.txt; rows: 186083

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_b7537e8ae7b2_dc9f7fa92b

Edition: DME25-C; member: DMEPEN25_JUL.txt; rows: 2650

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_9716ff33d7b4_321a9e3d56

Edition: DME25-B; member: DMEPOS25_APR.txt; rows: 186083

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_4f40c0439259_46c5647a00

Edition: DME25-A; member: DMEPEN_JAN.txt; rows: 2650

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_4f40c0439259_cc002a7696

Edition: DME25-A; member: DMEPOS_JAN.txt; rows: 184811

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_9fb488023d8e_048fae9eee

Edition: DME24-D; member: DMEPOS_OCT.txt; rows: 184122

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_7ac3037e756a_20d5f3ca10

Edition: DME24-C; member: DMEPOS_Jul.txt; rows: 183327

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_f45e4398b6b0_e2cc614cc9

Edition: DME24-B; member: DMEPEN_APR.txt; rows: 2809

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_f45e4398b6b0_90db17dd95

Edition: DME24-B; member: DMEPOS_APR.txt; rows: 183327

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_8b4c6e43ffd0_46c5647a00

Edition: DME24-A; member: DMEPEN_JAN.txt; rows: 2597

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_8b4c6e43ffd0_cc002a7696

Edition: DME24-A; member: DMEPOS_JAN.txt; rows: 182691

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_2886030d7890_048fae9eee

Edition: DME23-D; member: DMEPOS_OCT.txt; rows: 178716

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_bfc4cc5c2746_790b3da305

Edition: DME23-B; member: DMEPOS_Apr.txt; rows: 178451

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_34cdbb157bf2_c8da9df692

Edition: DME23-A; member: DMEPEN_Jan.txt; rows: 2597

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_34cdbb157bf2_22659b411a

Edition: DME23-A; member: DMEPOS_Jan.txt; rows: 177921

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_b379da0d4de5_bf27ce361a

Edition: DME22-R; member: DMEPOS_Nov.txt; rows: 177921

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_47a54d24b6c1_84ddb8573f

Edition: DME22-D; member: DMEPOS_Oct.txt; rows: 177921

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_f0d9b2520b13_c8da9df692

Edition: DME22-A; member: DMEPEN_Jan.txt; rows: 2597

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_f0d9b2520b13_22659b411a

Edition: DME22-A; member: DMEPOS_Jan.txt; rows: 176861

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_c7143ed0d8b7_84ddb8573f

Edition: DME21-D; member: DMEPOS_Oct.txt; rows: 176808

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_4df6d28cae26_33fed5111d

Edition: DME21-B; member: DMEPEN_Apr.txt; rows: 2597

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_4df6d28cae26_790b3da305

Edition: DME21-B; member: DMEPOS_Apr.txt; rows: 176808

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_7c87b749f39a_c8da9df692

Edition: DME21-A; member: DMEPEN_Jan.txt; rows: 2597

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_7c87b749f39a_22659b411a

Edition: DME21-A; member: DMEPOS_Jan.txt; rows: 176808

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_54d5e4da37e4_22659b411a

Edition: DME-21AR; member: DMEPOS_Jan.txt; rows: 176808

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_36bc2f19b2df_ef56f37998

Edition: DME20-CARES; member: DMEPEN_CARES.txt; rows: 2544

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_36bc2f19b2df_a46fac02e9

Edition: DME20-CARES; member: DMEPOS_CARES.txt; rows: 171349

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_89a13b89f01f_c859ca110f

Edition: DME20-C; member: DMEPEN20_JUL.txt; rows: 2597

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_89a13b89f01f_431efa7d32

Edition: DME20-C; member: DMEPOS20_JUL.txt; rows: 176967

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_42ed9fa0a608_46c5647a00

Edition: DME20-A; member: DMEPEN_JAN.txt; rows: 2544

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_42ed9fa0a608_cc002a7696

Edition: DME20-A; member: DMEPOS_JAN.txt; rows: 171349

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_9ee9d694e356_9c977034a7

Edition: DME19_B; member: DME19_APR.txt; rows: 170925

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_3dc6aab85704_048fae9eee

Edition: DME19-D; member: DMEPOS_OCT.txt; rows: 171349

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_e5983de62f9d_be3ede6086

Edition: DME19-C; member: DMEPOS_JUL.txt; rows: 171296

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_734922e75828_46c5647a00

Edition: DME19-A; member: DMEPEN_JAN.txt; rows: 2544

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_f6bc8efe2f54_a83ef29c42

Edition: DME18-IFC; member: DMEPOS_IFC.txt; rows: 170766

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_f6bc8efe2f54_dec40f0a82

Edition: DME18-IFC; member: PEN_IFC.txt; rows: 2544

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_9d16378626e3_be3ede6086

Edition: DME18-C; member: DMEPOS_JUL.txt; rows: 170766

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_7646c4c4cb2c_90db17dd95

Edition: DME18-B; member: DMEPOS_APR.txt; rows: 155608

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_4c67d09b48a7_46c5647a00

Edition: DME18-A; member: DMEPEN_JAN.txt; rows: 2385

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_4c67d09b48a7_cc002a7696

Edition: DME18-A; member: DMEPOS_JAN.txt; rows: 155078

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `rural_indicator`, `short_description`

## text_28fa18c3615a_f879a0a1d8

Edition: DME17-A; member: DMEPEN_JAN_12222016.txt; rows: 2385

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_e9d00c7f3d2f_e737c54465

Edition: DME16-C; member: DMEPENP2 PUBLIC_2016_CURES RERUN_V0418.txt; rows: 2756

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_55e0cfbc4c53_fc16b12253

Edition: DME16-A; member: DMEPEN_JAN_V1208.txt; rows: 2756

`year`, `hcpcs`, `modifier`, `second_modifier`, `original_base_year_fee`, `state`, `updated_fee_schedule_amount`, `rural_indicator`, `short_description`

## text_88ffa76413ab_08669413b6

Edition: DME15-D; member: DME2015_October.txt; rows: 153117

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_007c3f301d73_bc62afdba9

Edition: DME13_B.zip; member: DME2013 APR.txt; rows: 158417

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_2b2583d6e336_dab0e72db9

Edition: DME13_A.zip; member: DME2013 JAN.txt; rows: 158417

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_83226d3baeb1_c230627850

Edition: DME13-C; member: DME2013 JUL.txt; rows: 158470

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_dc50fc31a74a_3e88aead3b

Edition: DME12_C; member: DME2012 JUL.txt; rows: 158311

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_cba11b35dcd0_aaf8d90df0

Edition: DME12_A; member: DME2012 JAN.txt; rows: 158311

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_ce0b1aa9c713_c0056afdae

Edition: DME11_C; member: DME11_JULY.TXT; rows: 158152

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_15d874fd6d60_7cff4078ae

Edition: DME11_A; member: DME2011JAN.TXT; rows: 158258

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_39e01a877a05_0095dc972d

Edition: DME10_OCT; member: DME OCT 2010 Release.txt; rows: 158470

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_dbce01b2ed30_7bfe31e0d4

Edition: DME10_C; member: DME JULY 2010 PUF MAY 25 2010.txt; rows: 158470

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_90e7e141eda2_4eb98a2c38

Edition: d10_janR; member: d10_janR.txt; rows: 158470

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_9b8dc1a8691a_6e11f43c72

Edition: D08_JANR2.zip; member: d08_jan.txt; rows: 139443

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`

## text_80f0dbab2530_4fe90624ad

Edition: d05_Janr2.zip; member: d05_jan.txt; rows: 127412

`year`, `hcpcs`, `modifier`, `second_modifier`, `jurisdiction`, `category`, `status`, `region`, `state`, `original_base_year_fee`, `ceiling`, `floor`, `updated_fee_schedule_amount`, `gap_fill_indicator`, `pricing_change_indicator`, `short_description`
