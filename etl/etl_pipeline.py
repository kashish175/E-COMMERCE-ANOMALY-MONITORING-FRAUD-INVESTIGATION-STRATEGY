import pandas as pd
import numpy as np
import os

print("Starting ETL Pipeline...")

# ------- Load Raw datasets --------
def load_data(data_dir="data/"):
    data = {}
    # Load CSVs files
    csv_files = ['users', 'sessions', 'orders', 'order_items', 
                 'payments', 'shipments', 'refunds', 'coupons']
    for file in csv_files:
        data[file] = pd.read_csv(f"{data_dir}{file}.csv")
    
    # Load JSON files
    data['products'] = pd.read_json(f"{data_dir}products.json")
    return data
raw_data = load_data()

print("Raw datasets loaded successfully.")

# ==== Checking for missing values in raw data before cleaning ====
print("\n=== Raw Data Missing Values Profile ===")
for dataset_name, df in raw_data.items():
    missing_counts = df.isnull().sum()
    missing_cols = missing_counts[missing_counts > 0]
    
    if not missing_cols.empty:
        print(f"\n{dataset_name.upper()} (Total Rows: {len(df)}):")
        print(missing_cols.to_string())
    else:
        print(f"\n{dataset_name.upper()}: 0 missing values")
print("\n=======================================\n")


# ------- Cleaning and Standardizing the raw datasets --------
def clean_data(data):
    cleaned_data = {}
    
    for name, df in data.items():
        # A. Removing exact duplicate rows 
        df = df.drop_duplicates().copy()  # using .copy() to avoid SettingWithCopyWarning in pandas
        
        # B. Standardizing string casing (lowercase) 
        string_cols = df.select_dtypes(include=['object']).columns
        for col in string_cols:
            df[col] = df[col].astype(str).str.lower().str.strip()
            # Convert literal 'nan' text back into real Null values
            df.loc[:, col] = df.loc[:, col].replace('nan', np.nan)
            
        cleaned_data[name] = df

    # C. Converting all time/date columns to Datetime objects
    # errors='coerce' turns unparseable junk data into NaT (Not a Time) instead of crashing the script.
    
    # 1. Orders Dataset
    if 'order_ts' in cleaned_data['orders'].columns:
        cleaned_data['orders']['order_ts'] = pd.to_datetime(cleaned_data['orders']['order_ts'], errors='coerce')
        
    # 2. Users Dataset
    if 'signup_date' in cleaned_data['users'].columns:
        # pd.to_datetime handles dates without times perfectly (defaults time to 00:00:00)
        cleaned_data['users']['signup_date'] = pd.to_datetime(cleaned_data['users']['signup_date'], errors='coerce')
        
    # 3. Sessions Dataset
    if 'session_ts' in cleaned_data['sessions'].columns:
        cleaned_data['sessions']['session_ts'] = pd.to_datetime(cleaned_data['sessions']['session_ts'], errors='coerce')
        
    # 4. Payments Dataset
    if 'payment_ts' in cleaned_data['payments'].columns:
        cleaned_data['payments']['payment_ts'] = pd.to_datetime(cleaned_data['payments']['payment_ts'], errors='coerce')
        
    # 5. Refunds Dataset
    if 'refund_ts' in cleaned_data['refunds'].columns:
        cleaned_data['refunds']['refund_ts'] = pd.to_datetime(cleaned_data['refunds']['refund_ts'], errors='coerce')
        
    # 6. Shipments Dataset (multiple timestamp columns)
    shipment_time_cols = ['shipped_ts', 'delivered_ts', 'rto_ts'] 
    for col in shipment_time_cols:
        if col in cleaned_data['shipments'].columns:
            cleaned_data['shipments'][col] = pd.to_datetime(cleaned_data['shipments'][col], errors='coerce')

    # Create binary RTO flag while keeping the NaT timestamps intact
    if 'rto_ts' in cleaned_data['shipments'].columns:
        cleaned_data['shipments']['is_rto'] = cleaned_data['shipments']['rto_ts'].notna().astype(int)

    # D. Handling Missing Values

    # ---- Orders Dataset ----
    # Deleting rows where `order_id` or `user_id` is missing.
    cleaned_data['orders'] = cleaned_data['orders'].dropna(subset=['order_id', 'user_id'])
    
    # Imputting missing `coupon_id` with 'no_coupon'.
    if 'coupon_id' in cleaned_data['orders'].columns:
        cleaned_data['orders']['coupon_id'] = cleaned_data['orders']['coupon_id'].replace(
            'nan', 'no_coupon').fillna('no_coupon')

    # Imputting missing `discount_amount` with 0.
    if 'discount_amount' in cleaned_data['orders'].columns:
        cleaned_data['orders']['discount_amount'] = cleaned_data['orders']['discount_amount'].fillna(0)

    # Imputting missing `device` with 'unknown' .
    if 'device' in cleaned_data['orders'].columns:
        cleaned_data['orders']['device'] = cleaned_data['orders']['device'].fillna('unknown')

    # Imputting the missing `shipping_pincode` with 'unknown'.
    if 'shipping_pincode' in cleaned_data['orders'].columns:
        cleaned_data['orders']['shipping_pincode'] = cleaned_data['orders']['shipping_pincode'].fillna('unknown').astype(str).str.replace('.0', '', regex=False)

    # --- Payments Dataset ---    
    # Imputting the missing `failure_reason` with 'not_applicable'.  
    if 'failure_reason' in cleaned_data['payments'].columns:
        cleaned_data['payments']['failure_reason'] = cleaned_data['payments']['failure_reason'].replace(
            'nan', 'not_applicable').fillna('not_applicable')

    # ---- Sessions Dataset ----
    # Imputting missing `device_id`  with 'unknown'.
        cleaned_data['sessions']['device_id'] = cleaned_data['sessions']['device_id'].replace(
            'nan', 'unknown').fillna('unknown')

    # Imputting missing `channel` with 'unknown'.    
    if 'channel' in cleaned_data['sessions'].columns:
        cleaned_data['sessions']['channel'] = cleaned_data['sessions']['channel'].replace(
            'nan', 'unknown').fillna('unknown')

    # Imputting missing `user_id` with 'guest'.
    if 'user_id' in cleaned_data['sessions'].columns:
        cleaned_data['sessions']['user_id'] = cleaned_data['sessions']['user_id'].replace('nan', 'guest').fillna('guest')

    # Imputting missing `device` with 'unknown'.
        cleaned_data['sessions']['device'] = cleaned_data['sessions']['device'].fillna('unknown')

    # Imputting missing `pincode` with 'unknown'.
    if 'pincode' in cleaned_data['sessions'].columns:
        cleaned_data['sessions']['pincode'] = cleaned_data['sessions']['pincode'].fillna('unknown').astype(str).str.replace('.0', '', regex=False)

    # ---- Users Dataset ---
    # Imputting missing `home_pincode` with 'unknown'.
    if 'home_pincode' in cleaned_data['users'].columns:
        cleaned_data['users']['home_pincode'] = cleaned_data['users']['home_pincode'].fillna('unknown').astype(str).str.replace('.0', '', regex=False)

    # --- Coupons Dataset ---
    # Imputting missing `allowed_category` with 'site-wide'.
        cleaned_data['coupons']['allowed_category'] = cleaned_data['coupons']['allowed_category'].fillna('site-wide')

    # ---- Refunds Dataset ---
    # Imputting missing `refund_reason` with 'unknown'.
    if 'refund_reason' in cleaned_data['refunds'].columns:
        cleaned_data['refunds']['refund_reason'] = cleaned_data['refunds']['refund_reason'].fillna('unknown')

    # Reference Lookup for order_items using products.json
    items = cleaned_data['order_items']
    products = cleaned_data['products']
  
    item_id_col = 'product_id' 
    
    if item_id_col in items.columns and item_id_col in products.columns:
        # Merging to bring in the category from the products catalog
        merged_items = items.merge(products[[item_id_col, 'category']], on=item_id_col, how='left')
        
        # If any categories are missing after the join, fill them with 'unknown'
        merged_items['category'] = merged_items['category'].fillna('unknown')
        
        # Saving it back to the cleaned dictionary
        cleaned_data['order_items'] = merged_items
      
    return cleaned_data
clean_df = clean_data(raw_data)

print("Data cleaning and standardization completed successfully.")


# === Checking for missing values in cleaned data ===

print("\n=== Missing Values after Cleaning ===")
for dataset_name, df in clean_df.items():
    # Calculate the sum of missing values per column
    missing_counts = df.isnull().sum()
    
    # Filter to only show columns that actually have missing values
    missing_cols = missing_counts[missing_counts > 0]
    
    if not missing_cols.empty:
        print(f"\n{dataset_name.upper()} (Total Rows: {len(df)}):")
        print(missing_cols.to_string())
    else:
        print(f"\n{dataset_name.upper()}: 0 missing values ")
print("\n===================================")
 

# Output 1: fact_orders_enriched.csv (1 row per order)

def build_fact_orders_enriched(clean_df):
    # 1. Extracting tables for easier referencing
    orders = clean_df['orders']
    users = clean_df['users']
    payments = clean_df['payments']
    items = clean_df['order_items']

    # 2. Pre-Aggregate Tables
    # Payments: count failures per order
    payment_agg = payments.groupby('order_id').agg(
        payment_fail_count_before_success=('payment_status', lambda x: (x == 'failed').sum())
    ).reset_index()

    # Items: calculate quantities and find the top category per order
    items_agg = items.groupby('order_id').agg(
        item_count=('product_id', 'nunique'),
        total_qty=('quantity', 'sum'),
        top_category=('category', lambda x: x.mode()[0] if not x.mode().empty else 'unknown')
    ).reset_index()

    # 3. Base Joins (1 row per order) 
    enriched = orders.merge(users, on='user_id', how='left') \
                     .merge(payment_agg, on='order_id', how='left') \
                     .merge(items_agg, on='order_id', how='left')

    # 4. Engineering the 10 Risk Signals

    # Signal 1: payment_fail_count_before_success
    enriched['payment_fail_count_before_success'] = enriched['payment_fail_count_before_success'].fillna(0)

    # Signal 2: device_reuse_count 
    device_reuse = enriched.groupby('device_id')['user_id'].nunique().reset_index(name='device_reuse_count')
    enriched = enriched.merge(device_reuse, on='device_id', how='left')

    # Signal 3: pincode_reuse_count 
    if 'shipping_pincode' in enriched.columns:
        pincode_reuse = enriched.groupby('shipping_pincode')['user_id'].nunique().reset_index(name='pincode_reuse_count')
        enriched = enriched.merge(pincode_reuse, on='shipping_pincode', how='left')

    # Signal 4: late_night_order_flag 
    # 1 if order is between 12 AM (0) and 5 AM
    enriched['late_night_order_flag'] = enriched['order_ts'].dt.hour.apply(lambda x: 1 if 0 <= x <= 5 else 0)

    # Signal 5: cod_flag 
    enriched['cod_flag'] = np.where(enriched['payment_method'] == 'cod', 1, 0)

    # Signal 6: new_user_flag 
    # 1 if the order was placed within 24 hours of account creation
    enriched['new_user_flag'] = np.where(
        (enriched['order_ts'] - enriched['signup_date']).dt.total_seconds() <= 86400, 1, 0
    )

    # Signal 7: order_value_zscore_by_category 
    # Z = (Value - Mean) / StdDev. Filling with 0 if standard deviation can't be calculated.
    if 'gross_amount' in enriched.columns:
        enriched['order_value_zscore_by_category'] = enriched.groupby('top_category')['gross_amount'] \
                                                             .transform(lambda x: (x - x.mean()) / x.std()).fillna(0)

    # Signal 8: qty_outlier_flag 
    # 1 if total_qty is greater than the 99th percentile across all orders
    qty_99th_percentile = enriched['total_qty'].quantile(0.99)
    enriched['qty_outlier_flag'] = np.where(enriched['total_qty'] > qty_99th_percentile, 1, 0)

    # Signal 9: high_discount_flag 
    # 1 if discount percentage is over 50%
    if 'coupon_discount_pct' in enriched.columns:
        enriched['high_discount_flag'] = np.where(enriched['coupon_discount_pct'] >= 50.0, 1, 0)
    else:
        # Fallback if only discount_amount and gross_amount exist
        enriched['calculated_discount_pct'] = (enriched['discount_amount'] / enriched['gross_amount']) * 100
        enriched['high_discount_flag'] = np.where(enriched['calculated_discount_pct'] >= 50.0, 1, 0)

    # Signal 10: multi_coupon_user_flag 
    # 1 if the user has used more than 2 distinct coupons across their order history (indicating potential coupon abuse)
    if 'coupon_id' in enriched.columns:
        user_coupon_counts = enriched[enriched['coupon_id'] != 'no_coupon'].groupby('user_id')['coupon_id'].nunique().reset_index(name='distinct_coupons')
        enriched = enriched.merge(user_coupon_counts, on='user_id', how='left')
        enriched['distinct_coupons'] = enriched['distinct_coupons'].fillna(0)
        enriched['multi_coupon_user_flag'] = np.where(enriched['distinct_coupons'] >= 2, 1, 0)

    return enriched
fact_orders_enriched = build_fact_orders_enriched(clean_df)



# Output 2: fact_user_risk_weekly.csv (1 row per user per week)

def build_fact_user_risk_weekly(enriched_orders, clean_df):
    refunds = clean_df['refunds']
    shipments = clean_df['shipments']

    # 1. Creating the Weekly Cohort Column 
    # This converts the exact timestamp into the Monday of that specific week.
    enriched_orders['week_start'] = enriched_orders['order_ts'].dt.to_period('W').dt.start_time

    # 2. Preparing Refunds Data
    # Aggregating refunds at the order level (in case of partial/multiple refunds per order)
    if 'refund_amount' in refunds.columns:
        refund_agg = refunds.groupby('order_id').agg(
            refund_amount=('refund_amount', 'sum')
        ).reset_index()
    else:
        refund_agg = pd.DataFrame(columns=['order_id', 'refund_amount'])

    # 3. Preparing Shipments Data (RTO tracking) 
    # A shipment is considered RTO if the is_rto flag is 1.
    if 'is_rto' in shipments.columns:
        rto_agg = shipments.groupby('order_id').agg(
            is_rto=('is_rto', 'max') 
        ).reset_index()
    else:
        rto_agg = pd.DataFrame(columns=['order_id', 'is_rto'])

    # 4. Merging Refund and RTO data into the enriched orders
    orders_merged = enriched_orders.merge(refund_agg, on='order_id', how='left') \
                                   .merge(rto_agg, on='order_id', how='left')

    # Filling missing values for orders that had no refunds or RTOs
    orders_merged['refund_amount'] = orders_merged['refund_amount'].fillna(0)
    orders_merged['is_refunded'] = np.where(orders_merged['refund_amount'] > 0, 1, 0)
    orders_merged['is_rto'] = orders_merged['is_rto'].fillna(0)
    
    # Helper flag for coupon usage count 
    orders_merged['used_coupon_flag'] = np.where(orders_merged['coupon_id'] != 'no_coupon', 1, 0)

    # 5. Aggregating to the User-Week Level 
    user_weekly = orders_merged.groupby(['user_id', 'week_start']).agg(
        orders_count=('order_id', 'count'),
        net_revenue=('net_amount', 'sum'),
        refunds_count=('is_refunded', 'sum'),
        refund_amount=('refund_amount', 'sum'),
        coupon_orders_count=('used_coupon_flag', 'sum'),
        avg_discount_pct=('calculated_discount_pct', 'mean'), # Using the column we made in Output 1
        cod_orders_count=('cod_flag', 'sum'),
        rto_count=('is_rto', 'sum'),
        payment_failures_count=('payment_fail_count_before_success', 'sum')
    ).reset_index()

    # Clean up any NaN averages (if a user made 0 orders with discounts in a week)
    user_weekly['avg_discount_pct'] = user_weekly['avg_discount_pct'].fillna(0)

    # 6. Placeholder for Risk Score 
    user_weekly['risk_score_avg'] = 0.0
    # we will calculate the average risk score per user per week after we build the investigation queue in Output 3.

    return user_weekly
fact_user_risk_weekly = build_fact_user_risk_weekly(fact_orders_enriched, clean_df)


# Output 3: investigation_queue.csv 

def build_investigation_queue(enriched_orders):
    df = enriched_orders.copy()
    
    # 1. Defining the weights for each signal 
    weights = {
        'payment_fail_count_before_success': 20, # Will apply if count > 0
        'device_reuse_count': 15,                # Will apply if count > 2
        'new_user_flag': 10,
        'high_discount_flag': 10,
        'multi_coupon_user_flag': 10,
        'order_value_zscore_by_category': 10,    # Will apply if Z-score > 2
        'qty_outlier_flag': 10,
        'pincode_reuse_count': 5,                # Will apply if count > 3
        'late_night_order_flag': 5,
        'cod_flag': 5
    }

    # 2. Calculating points for each rule
    df['score_payment'] = np.where(df['payment_fail_count_before_success'] > 0, weights['payment_fail_count_before_success'], 0)
    df['score_device'] = np.where(df['device_reuse_count'] > 2, weights['device_reuse_count'], 0)
    df['score_new_user'] = df['new_user_flag'] * weights['new_user_flag']
    df['score_discount'] = df['high_discount_flag'] * weights['high_discount_flag']
    df['score_multi_coupon'] = df['multi_coupon_user_flag'] * weights['multi_coupon_user_flag']
    df['score_zscore'] = np.where(df['order_value_zscore_by_category'] > 2.0, weights['order_value_zscore_by_category'], 0)
    df['score_qty'] = df['qty_outlier_flag'] * weights['qty_outlier_flag']
    df['score_pincode'] = np.where(df['pincode_reuse_count'] > 3, weights['pincode_reuse_count'], 0)
    df['score_night'] = df['late_night_order_flag'] * weights['late_night_order_flag']
    df['score_cod'] = df['cod_flag'] * weights['cod_flag']

    # 3. Calculating Total Risk Score (Max ~ 100) 
    score_cols = [col for col in df.columns if col.startswith('score_')]
    df['risk_score'] = df[score_cols].sum(axis=1)
    
    # Cap score at 100 just in case
    df['risk_score'] = df['risk_score'].clip(upper=100)

    # 4. Defining Risk Bands 
    def assign_band(score):
        if score >= 60: return 'High'
        elif score >= 30: return 'Medium'
        else: return 'Low'
        
    df['risk_band'] = df['risk_score'].apply(assign_band)

    # 5. Extracting Top 3 Reasons and Evidence 
    # This function iterates through each row to find the highest scoring signals
    def get_top_reasons(row):
        # Creates a dictionary of the triggered scores
        row_scores = {col: row[col] for col in score_cols if row[col] > 0}
        
        # Sorts by highest score descending
        sorted_scores = sorted(row_scores.items(), key=lambda item: item[1], reverse=True)
        
        top_3_labels = []
        top_3_evidence = []
        
        for i in range(min(3, len(sorted_scores))):
            col_name = sorted_scores[i][0]
            # Map the score column back to the original feature column
            feature_name = col_name.replace('score_', '')
            
            # Fix mapping for special cases
            if feature_name == 'payment': feature_name = 'payment_fail_count_before_success'
            elif feature_name == 'device': feature_name = 'device_reuse_count'
            elif feature_name == 'zscore': feature_name = 'order_value_zscore_by_category'
            elif feature_name == 'qty': feature_name = 'qty_outlier_flag'
            elif feature_name == 'pincode': feature_name = 'pincode_reuse_count'
            elif feature_name == 'night': feature_name = 'late_night_order_flag'
            elif feature_name == 'discount': feature_name = 'high_discount_flag'
            elif feature_name == 'multi_coupon': feature_name = 'multi_coupon_user_flag'
            elif feature_name == 'cod': feature_name = 'cod_flag'
            elif feature_name == 'new_user': feature_name = 'new_user_flag'
            
            label = feature_name.replace('_', ' ').title()
            top_3_labels.append(label)
            top_3_evidence.append(f"{label}: {row[feature_name]}")
            
        return pd.Series([
            " | ".join(top_3_labels) if top_3_labels else "None",
            " | ".join(top_3_evidence) if top_3_evidence else "None"
        ])

    df[['top_3_reasons', 'evidence_fields']] = df.apply(get_top_reasons, axis=1)

    # 6. Recommended Action Mapping 
    def recommend_action(band):
        if band == 'High': return 'Auto-Cancel / Hold'
        elif band == 'Medium': return 'Manual Review / Call Verification'
        else: return 'Approve'
        
    df['recommended_action'] = df['risk_band'].apply(recommend_action)

   # 7. Final Formatting for Output 3
    # Filter only High and Medium risk for the Ops queue
    queue = df[df['risk_band'].isin(['High', 'Medium'])].copy()
    
    final_cols = [
        'order_id', 'risk_score', 'risk_band', 
        'top_3_reasons', 'recommended_action', 'evidence_fields'
    ]
    queue_formatted = queue[final_cols].sort_values(by='risk_score', ascending=False)
    
    # We return two things: the full scored dataframe (for Output 2) and the Ops Queue (for Output 3)
    return df, queue_formatted

# Unpack the two returned dataframes
full_scored_orders, investigation_queue = build_investigation_queue(fact_orders_enriched)


# ---- Completing Output 2 with Risk Scores from the Full dataset ----    
   
# Map the average risk score per user back to the weekly table using the full dataset
user_avg_scores = full_scored_orders.groupby('order_id')['risk_score'].mean().reset_index()
    
# Merging scores back to enriched orders to get user-level averages
orders_with_scores = fact_orders_enriched[['order_id', 'user_id', 'week_start']].merge(
    user_avg_scores, on='order_id', how='left')
weekly_scores = orders_with_scores.groupby(['user_id', 'week_start'])['risk_score'].mean().reset_index(
    name='risk_score_avg')
    
# Filling the placeholder in Output 2
fact_user_risk_weekly = fact_user_risk_weekly.drop(columns=['risk_score_avg']).merge(
    weekly_scores, on=['user_id', 'week_start'], how='left')
fact_user_risk_weekly['risk_score_avg'] = fact_user_risk_weekly['risk_score_avg'].fillna(0)
   

# --- Defining and creating the output directory ---
output_dir = "data/"
if not os.path.exists(output_dir):
        os.makedirs(output_dir)

# Exporting the curated DataFrames as CSV files to the output directory
print(f"Exporting files to {output_dir}...")

fact_orders_enriched.to_csv(f"{output_dir}fact_orders_enriched.csv", index=False)
print(" - Saved fact_orders_enriched.csv")

fact_user_risk_weekly.to_csv(f"{output_dir}fact_user_risk_weekly.csv", index=False)
print(" - Saved fact_user_risk_weekly.csv")

investigation_queue.to_csv(f"{output_dir}investigation_queue.csv", index=False)
print(" - Saved investigation_queue.csv")

print("ETL Pipeline completed successfully.")