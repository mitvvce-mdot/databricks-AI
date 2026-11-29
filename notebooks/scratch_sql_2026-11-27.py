# Databricks notebook source
# MAGIC %sql
# MAGIC select sum(notional_amount)
# MAGIC from leap_demo.conformed.icl_positions
# MAGIC where business_date = '2026-06-08'
# MAGIC and product_family = 'DEPOSITS'