# A spending alarm for the whole subscription. It sends email; it does NOT
# stop resources or cap spending.

resource "azurerm_consumption_budget_subscription" "monthly" {
  name            = "ridequeues-monthly"
  subscription_id = data.azurerm_subscription.current.id
  amount          = var.monthly_budget
  time_grain      = "Monthly"

  # Budgets must start on the first day of a month. timestamp() changes on
  # every run, so ignore_changes below stops Terraform from wanting to
  # "update" the start date each time.
  time_period {
    start_date = formatdate("YYYY-MM-01'T'00:00:00Z", timestamp())
  }

  # One notification per threshold: 50%, 80% and 100% of actual spend.
  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      enabled        = true
      threshold      = notification.value
      operator       = "GreaterThanOrEqualTo"
      threshold_type = "Actual"
      contact_emails = [var.alert_email]
    }
  }

  lifecycle {
    ignore_changes = [time_period]
  }
}
