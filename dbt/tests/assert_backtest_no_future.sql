select * from {{ ref('int_backtest_predictions') }} where latest_training_date>=local_date or training_days<2
