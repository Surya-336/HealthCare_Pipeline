code to check diff date format
  df_encounters.agg(
                  count(when(date_value.rlike(r"^\d{2}/\d{2}/\d{4}$"), 1)).alias("dd/MM/yyyy"),
                  count(when(date_value.rlike(r"^\d{4}-\d{2}-\d{2}$"), 1)).alias("yyyy-MM-dd"),
            ).show()