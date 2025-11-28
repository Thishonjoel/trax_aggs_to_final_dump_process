from datetime import datetime
import traceback
from sqlalchemy import create_engine, text,bindparam
import pandas as pd
import csv
import re,json,boto3,os,ast
import sys
# from awsglue.utils import getResolvedOptions
from io import BytesIO, StringIO
from openpyxl import load_workbook
import os
from botocore.exceptions import ClientError
import requests
from typing import List, Dict
import asyncio

DATABASE_URI = 'mysql+pymysql://root:Root%40123@127.0.0.1:3306/overbuilder'
# DATABASE_URI = 'mysql+pymysql://root:naveen2005bala@10.100.114.110:3306/overbuilder'
engine = create_engine(DATABASE_URI)
# session = boto3.Session(profile_name='scadaa')
s3_client = boto3.client('s3')
S3_ERROR_BUCKET = os.environ.get('S3_ERROR_BUCKET', 'cmc-app')
S3_ERROR_PREFIX = os.environ.get('S3_ERROR_PREFIX', 'file-upload-logs/')

# Normalize JSON strings to valid JSON format
def normalize_json(value):
    if not value:
        return None

    # Already dict or list
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)

    if isinstance(value, str):
        value = value.strip()
        try:
            # Case 1: Already valid JSON string
            return json.dumps(json.loads(value), ensure_ascii=False)
        except Exception:
            pass
        try:
            # Case 2: Python-style dict string
            py_obj = ast.literal_eval(value)
            return json.dumps(py_obj, ensure_ascii=False)
        except Exception as e:
            print(f"⚠️ Could not normalize JSON: {value[:100]}... Error: {e}")
            return None

    return None

# Build pricingTag XML snippet
def build_price_tag(plan):
    offer_duration = (plan.get("offer_duration") or "").strip().lower()
    offer_price = plan.get("offer_price") or "0"
    offer_contract_price = plan.get("offer_contract_price") or ""
    offer_contract_period = plan.get("offer_contract_period") or "0"
    fee_names = plan.get("fee_name", [])
    fee_prices = plan.get("fee_price", [])

    setup_price = plan.get("setup_price") or "0"
    install_price = plan.get("install_price") or "0"

    # Look for installation-related fee (case-insensitive)
    if isinstance(fee_names, list) and isinstance(fee_prices, list):
        for name, price in zip(fee_names, fee_prices):
            if "install" in name.lower():  # catches 'Installation', 'Install Fee', etc.
                install_price = price.strip()
                break  # stop after first match

    # Remove $ from offer_price and handle cases like "$100/monthly"
    offer_duration = ""
    if offer_price:
        offer_price_clean = offer_price.replace("$", "").strip()
        if "/" in offer_price_clean:
            price_part, duration_part = offer_price_clean.split("/", 1)
            offer_price = price_part.strip()
            offer_duration = duration_part.strip().lower()
        else:
            offer_price = offer_price_clean

    longterm_price = offer_price
    longterm_duration = offer_duration

    # Clean contract price
    if offer_contract_price:
        offer_contract_price_clean = offer_contract_price.replace("$", "").strip()
    else:
        offer_contract_price_clean = ""

    shortterm_price = offer_contract_price_clean if offer_contract_price_clean not in ["", "0", "0.00"] else offer_price
    shortterm_duration = offer_duration

    # Convert duration
    duration_map = {
        "month": 30, "monthly": 30,
        "year": 365, "yearly": 365,
        "day": 1, "daily": 1,
        "week": 7, "weekly": 7,
        "quater": 90, "quaterly": 90,
        "half yearly": 180, "halfyearly": 180,
        "half year": 180, "halfyear": 180,
        "": 180
    }
    offer_duration_days = duration_map.get(offer_duration, 0)

    # Build priceTag XML
    price_tag = ""

    offer_contract_period = plan.get("offer_contract_period") or ""

    # Long term
    if longterm_price and longterm_price != "0":
        price_tag += f"<PriceLongTermFees>{longterm_price}</PriceLongTermFees>"
        price_tag += f"<DurationLongTermFees>{offer_contract_period}</DurationLongTermFees>"
        price_tag += "<TermStartLongTermFees>0</TermStartLongTermFees>"
    else:
        price_tag += "<PriceLongTermFees>0</PriceLongTermFees>"
        price_tag += "<DurationLongTermFees>0</DurationLongTermFees>"
        price_tag += "<TermStartLongTermFees>0</TermStartLongTermFees>"

    # Short term
    if shortterm_price and shortterm_price != "0":
        price_tag += f"<PriceShortTermFees>{shortterm_price}</PriceShortTermFees>"
        price_tag += f"<DurationShortTermFees>{shortterm_duration}</DurationShortTermFees>"
        price_tag += "<TermStartShortTermFees>0</TermStartShortTermFees>"
    else:
        price_tag += "<PriceShortTermFees>0</PriceShortTermFees>"
        price_tag += "<DurationShortTermFees>0</DurationShortTermFees>"
        price_tag += "<TermStartShortTermFees>0</TermStartShortTermFees>"

    # Setup/Install/Deposit
    price_tag += f"<DurationSetupFees>{setup_price}</DurationSetupFees>"
    price_tag += f"<SetupInstallFees>{install_price}</SetupInstallFees>"
    price_tag += "<SetupDepositFees>0</SetupDepositFees>"

    return price_tag

def flatten_field(value):
    """Return a comma-joined string if list, otherwise return the value or empty string."""
    if isinstance(value, list):
        return ", ".join(str(v) for v in value)
    elif isinstance(value, (tuple, set)):
        return ", ".join(str(v) for v in list(value))
    elif value is None:
        return ""
    else:
        return str(value)
    
def clean_price(value):
    """Convert '$64.99' or '64.99' → float 64.99"""
    if value is None:
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    # Remove $, commas, and spaces
    value = value.replace('$', '').replace(',', '').strip()
    try:
        return float(value)
    except ValueError:
        return 0.0

# addtodump table
async def addtoDumpTable():
    try:
        with engine.connect() as conn:
            result = conn.execute(text("SELECT * FROM trax_aggregation_rawsource where filename ='ob_process_files/provider_data_2025-11-26T07-04-17-130Z_2025-11-19_to_2025-11-26.csv'"))
            rows = result.mappings().all()  # each row is now a dict-like object
            

        insert_rows = []
        for row in rows:
            enriched_plans_json = normalize_json(row.get("data"))

            offerState = row["state"] or ""
            offerCity  = row["city"] or ""
            offerZip   = row["zip"] or ""
            offerAddr  = row["address"] or ""
            provider_name = row["provider"] or ""
            if enriched_plans_json:
                try:
                    parsed = json.loads(enriched_plans_json)
                    plans = parsed.get("enriched_data", {}).get("plans", [])
                    # plans = parsed.get("plans", [])
                    if provider_name == "":
                        provider_name = parsed.get("provider_name") or parsed.get("provider") or ""

                    traxob_offer_id = 1

                    for plan in plans:
                        offerID = f"{traxob_offer_id}lone{datetime.now().strftime('%Y%m%d')}{provider_name[:3].lower()}"

                        raw_fee_names = plan.get("fee_name") or []
                        raw_fee_prices = plan.get("fee_price") or []

                        # Normalize both to lists
                        if isinstance(raw_fee_names, str):
                            fee_names = [n.strip() for n in raw_fee_names.split(",") if n.strip()]
                        elif isinstance(raw_fee_names, list):
                            fee_names = [n.strip() for n in raw_fee_names if isinstance(n, str)]
                        else:
                            fee_names = []

                        if isinstance(raw_fee_prices, str):
                            fee_prices = [p.strip() for p in raw_fee_prices.split(",") if p.strip()]
                        elif isinstance(raw_fee_prices, list):
                            fee_prices = [p.strip() for p in raw_fee_prices if isinstance(p, str)]
                        else:
                            fee_prices = []

                        fees_dict = {}

                        # Fill available fees
                        for i, (name, price) in enumerate(zip(fee_names, fee_prices), start=1):
                            if i > 4:
                                break
                            fees_dict[f"fee_name{i}"] = name
                            fees_dict[f"fee_price{i}"] = price

                        # Ensure all 4 fee slots exist
                        for i in range(1, 5):
                            fees_dict.setdefault(f"fee_name{i}", None)
                            fees_dict.setdefault(f"fee_price{i}", None)

                        # Example for cleaning price
                        price_val = str(plan.get("offer_contract_price", "")).strip()
                        price_clean = price_val.replace('$', '').replace(',', '') 

                        mapped_row = {
                            "providerURL": parsed.get("current_url") or "",
                            "ob_offer_id": traxob_offer_id,
                            "state": offerState,
                            "city": offerCity,
                            "zip": offerZip,
                            "address": offerAddr,
                            "ProviderID": traxob_offer_id,
                            "OfferID": offerID,
                            "providerName": provider_name,
                            "OfferName": plan.get("plan_name") or plan.get("offer_name"),
                            "cleansedOfferName": plan.get("cleansed_offer_name"),
                            "offerType": "Residential",
                            "DisplayCategoryOfferType": plan.get("offer_type"),
                            "price": clean_price(plan.get("offer_price")),
                            "duration": plan.get("offer_duration"),
                            "offerHighlights": plan.get("offer_highlights"),
                            "ShortDescription": plan.get("offer_description"),
                            "fpOfferType": plan.get("offer_service_type"),
                            "region_name": plan.get("ob_geo"),
                            "active": "Y",
                            "updatedFlag": "N",
                            "source_from": "trax",
                            "lastCheckDate": datetime.now().strftime("%Y-%m-%d"),
                            "pricingTag": build_price_tag(plan),
                            "downloadSpeed": plan.get("offer_download_speed") or "",
                            "uploadSpeed": plan.get("offer_upload_speed") or "",
                            "contract_price": plan.get("offer_contract_price") if price_clean.replace('.', '', 1).isdigit() else plan.get("offer_price") or "0",
                            "contract_duration" : plan.get("offer_contract_period") or "0",
                            "NamePromotion" : plan.get("promotion_name") or "",
                            "PromotionValue" : plan.get("promotion_price") or "",
                            "DescriptionPromotion" : plan.get("promotion_description") or "",
                            "startDate" : None,
                            "equipment_name": flatten_field(plan.get("equipment_name")),
                            "equipment_price": flatten_field(plan.get("equipment_price")),
                            "equipment_duration": flatten_field(plan.get("equipment_duration")),
                            "availableForExistingCustomer": flatten_field(plan.get("availableForExistingCustomer"))[:1],
                            "availableForNewCustomer": flatten_field(plan.get("availableForNewCustomer"))[:1],
                            # "internetPackage" : plan.get("internetPackageType") or "",
                            "internetPackage" : "Y",
                            "tvPackage" : plan.get("tvPackage") or "",
                            "phonePackage" : plan.get("phonePackage") or "",
                            "numChannels" : plan.get("numChannels") or "",
                            "channnel_URL" : plan.get("Channnel_URL") or "",
                            "isHbo" : flatten_field(plan.get("isHbo"))[:1],
                            "isCinemax" : flatten_field(plan.get("isCinemax"))[:1],
                            "isShowtime" : flatten_field(plan.get("isShowtime"))[:1],
                            "isStarz" : flatten_field(plan.get("isStarz"))[:1],
                            "localPhoneCall" : plan.get("localPhoneCall") or "",
                            "distancePhoneCall" : plan.get("distancePhoneCall") or "",
                            "bonusPrice" : plan.get("bonusprice") or "",
                            "bonusStartDate" : plan.get("bonusStartDate") or None,
                            "BonusEndDate" : plan.get("bonusEndDate") or None,
                            "data":"Y",
                            "video":"N",
                            "voice":"N",
                            "mrc":clean_price(plan.get("offer_price")),
                            "shortTermMrc":clean_price(plan.get("offer_price")),
                            "longTermPricing":clean_price(plan.get("offer_price")),
                            "shortTermPricing":clean_price(plan.get("offer_price")),
                        }
                        mapped_row.update(fees_dict)

                        # 🔍 Debug: detect any list/dict values before insert
                        for key, value in mapped_row.items():
                            if isinstance(value, (list, tuple, dict)):
                                print(f"⚠️ Non-scalar value detected for OfferID {offerID}, column '{key}': {value}")

                        traxob_offer_id += 1
                        insert_rows.append(mapped_row)
                except Exception as e:
                    print(f"Error parsing enriched_plans JSON: {e}")

        if insert_rows:
            columns = insert_rows[0].keys()
            insert_stmt = text(f"""
                INSERT INTO aggregated_offerpromotionmaster ({', '.join(columns)})
                VALUES ({', '.join([f':{col}' for col in columns])})
            """)
            with engine.begin() as conn:
                conn.execute(insert_stmt, insert_rows)
            print(f"✅ Inserted {len(insert_rows)} rows into aggregated_offerpromotionmaster")
        else:
            print("⚠️ No enriched plans found to insert.")

    except Exception as e:
        print(f"Error in addtoDumpTable: {e}")
# Primary Action
async def fileAction(file_data):
    # insert into dump table directly if no file data

    # await addtoDumpTable()
    # return
    
    try:
        bucket = file_data.get("bucket")
        key = file_data.get("key")
        file_path = file_data.get("file_source")

        body = None
        try:
            #  Try S3 first
            if bucket and key:
                csv_obj = s3_client.get_object(Bucket=bucket, Key=key)
                body = csv_obj['Body'].read().decode('utf-8')
                print(f"Fetched file from S3: {bucket}/{key}")
        except Exception as e:
            print(f"S3 fetch failed ({bucket}/{key}): {e}")

        #  Fallback to local
        if body is None and file_path and os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as f:
                body = f.read()
            print(f"Fetched file from local path: {file_path}")

        if not body:
            print(f" File not found in S3 or local: {key or file_path}")
            return

        # Parse CSV
        csv_reader = csv.DictReader(StringIO(body))
        rows = [row for row in csv_reader]

        # print(f"Parsed {(rows)} rows from CSV")

        if rows:
            # Normalize enriched_data JSON before insert
            for row in rows:
                if "enriched_data" in row:
                    row["enriched_data"] = normalize_json(row["enriched_data"])
                row["filename"] = file_path or key  # store filename or S3 key
                

            table_name = "trax_aggregation_rawsource"
            columns = rows[0].keys()

            insert_stmt = text(f"""
                INSERT INTO {table_name} ({', '.join(columns)})
                VALUES ({', '.join([f':{col}' for col in columns])})
            """)

            with engine.begin() as conn:
                conn.execute(insert_stmt, rows)

            print(f"✅ Inserted {len(rows)} rows into {table_name}")
            await addtoDumpTable()
        else:
            print("⚠️ No data found in CSV")

    except Exception as e:
        print(f" Error occurred: {e}")



if __name__ == "__main__":
    print("🔥 Starting Glue job execution")

    try:
        with engine.connect() as conn:
            result = conn.execute(text("SELECT NOW()"))
            print(" Connected to MySQL, current time:", result.scalar())
    except Exception as e:
        print(" Connection failed:", e)

    if '--FileId' in sys.argv:
        # args = getResolvedOptions(sys.argv, ['FileId', 'Bucket', 'Key', 'FileSource', 'LocalPath'])
        bucket = args['Bucket']
        key = args['Key']
        file_id = args['FileId']
        file_source = args['FileSource']

        file_data = {
            "bucket": bucket,
            "key": key,
            "file_id": file_id,
            "file_source": file_source
        }
    else:
        # No CLI args → default to this file (try S3 first, else local)
        file_data = {
            "file_source": "ob_process_files/provider_data_2025-11-26T07-04-17-130Z_2025-11-19_to_2025-11-26.csv"
        }

   
    asyncio.run(fileAction(file_data))

