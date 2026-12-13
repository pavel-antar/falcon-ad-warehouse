"""Small public reference datasets and native Spark feature expressions."""

import json
import subprocess
from datetime import timedelta

import holidays
from pyspark.sql import functions as F


def references(root, start, end):
    root.mkdir(exist_ok=True, parents=True)
    fx = root / f"usd-{start}-{end}.json"
    url = f"https://api.frankfurter.dev/v1/{start - timedelta(days=9)}..{end}?base=USD"
    if not fx.exists():
        response = subprocess.check_output(["curl", "-fsSL", "--retry", "3", url])
        payload = json.loads(response)
        if payload["base"] != "USD" or not payload["rates"]:
            raise ValueError("Invalid Frankfurter response")
        temporary = fx.with_suffix(".tmp")
        temporary.write_bytes(response)
        temporary.replace(fx)
    rates = json.loads(fx.read_text())["rates"]
    calendars = {
        code: holidays.country_holidays(code, years=range(start.year, end.year + 1))
        for code in holidays.list_supported_countries()
        if len(code) == 2
    }
    return rates, calendars


def latest_quotes(spark, request_date, rates):
    # Only use a quote published on a completed UTC day.
    quotes = {}
    for quote_date in sorted(rates):
        if quote_date < str(request_date):
            quotes.update({code: (value, quote_date) for code, value in rates[quote_date].items()})
    quotes["USD"] = (1.0, str(request_date))
    return spark.createDataFrame(
        [(currency, float(units), quote_date) for currency, (units, quote_date) in quotes.items()],
        "currency string, units_per_usd double, fx_date string",
    )


def add_context(frame, request_date, rates, calendars):
    fx = latest_quotes(frame.sparkSession, request_date, rates)
    supported_country = F.col("country").isin(list(calendars))
    holiday_countries = [code for code, calendar in calendars.items() if request_date in calendar]
    result = frame.join(F.broadcast(fx), "currency", "left")
    return (
        result.withColumn("amount_usd", usd(F.col("amount"), F.col("units_per_usd")))
        .withColumn("is_holiday", F.when(supported_country, F.col("country").isin(holiday_countries)))
        .withColumn("hour_utc", F.hour("request_at"))
        .withColumn("weekday", F.weekday("request_at"))
    )


def usd(amount, units):
    return F.when(units > 0, F.round(amount / units, 2).cast("decimal(20,2)"))


def device_features(frame):
    user_agent = F.lower("user_agent")
    device = (
        F.when(user_agent.rlike("ipad|tablet|android(?!.*mobile)"), "tablet")
        .when(user_agent.rlike("mobile|iphone|android|ipod"), "mobile")
        .when(user_agent.rlike("windows|macintosh|linux|cros"), "desktop")
    )
    os_name = (
        F.when(user_agent.rlike("iphone|ipad|ipod"), "iOS")
        .when(user_agent.contains("android"), "Android")
        .when(user_agent.contains("windows"), "Windows")
        .when(user_agent.contains("macintosh"), "macOS")
        .when(user_agent.contains("linux"), "Linux")
    )
    browser = (
        F.when(user_agent.rlike("edg(e|a|ios)?/"), "Edge")
        .when(user_agent.contains("opr/"), "Opera")
        .when(user_agent.rlike("firefox|fxios"), "Firefox")
        .when(user_agent.rlike("chrome|crios"), "Chrome")
        .when(user_agent.contains("safari"), "Safari")
    )
    return (
        frame.withColumn("device_type", device.otherwise("unknown"))
        .withColumn("os", os_name.otherwise("unknown"))
        .withColumn("browser", browser.otherwise("unknown"))
    )


def history(slots, request_date):
    """The input already excludes slots delivered on or after the request date."""
    last_complete_day = request_date - timedelta(days=1)
    conversion_known = F.col("converted_day") < F.lit(request_date)
    rates = []
    for window_days in (7, 28):
        first_day = request_date - timedelta(days=window_days)
        in_window = F.col("shown_day").between(first_day, last_complete_day)
        converted = F.count_if(in_window & conversion_known)
        shown = F.count_if(in_window)
        # No eligible slots means an unknown rate.
        rates.append(F.try_divide(converted, shown).alias(f"publisher_cvr_{window_days}d"))
    return slots.where("publisher_id is not null").groupBy("publisher_id").agg(*rates)
