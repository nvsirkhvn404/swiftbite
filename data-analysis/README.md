# Data Analysis

This folder contains the Power BI project for SwiftBite. The report reads the Gold tables with DirectQuery and presents a four-page dashboard for revenue, delivery operations, supply, and customer experience.

## Project files

| Path | Purpose |
|---|---|
| `swiftbite.pbip` | Power BI project entry point. Open this file in Power BI Desktop. |
| `swiftbite.Report/` | Report definition: pages, visuals, bookmarks, theme, and bundled custom visual. |
| `swiftbite.SemanticModel/` | TMDL semantic model: tables, relationships, and DAX measures. |

## Semantic model

| Item | Value |
|---|---|
| Source | `swiftbite.gold` on Databricks |
| Storage mode | DirectQuery |
| Tables | Nine Gold tables, one calculated `DateTable`, one disconnected `_Measures` table |
| Relationships | 8 |
| Measures | 75 |
| Fact grain | One row per order in `fact_orders` |
| Page size | 1280 x 720 |

`fact_orders` is the center of the report model. It joins to `dim_customer`, `dim_restaurant`, `dim_driver`, `dim_city`, and `DateTable`. The date dimension is a calculated table built from `dim_date`; `dim_date` itself has no relationship and is used only as the source for the calendar.

`fact_order_items`, `fact_payments`, and `fact_support_tickets` are pass-through facts. Each one relates to `fact_orders` by `order_id`.

### Measure coverage

The 75 measures live in `_Measures` and are organized into display folders:

- **`01 Revenue, Orders & Payments` (9):** total, delivered, and cancelled orders, delivered GMV, 3-month moving average GMV, platform revenue, take rate, average order value, and payment success rate.
- **`02 Delivery & Operations` (9):** on-time deliveries, on-time rate, late rate, average delivery time and delay, cancellation rate, surge order rate, no-driver orders, and no-driver rate.
- **`03 Restaurants & Drivers` (6):** active restaurants and drivers, average restaurant and driver ratings, revenue per restaurant, and top-10 restaurant share.
- **`04 Customers & Retention` (4):** total customers, repeat customer rate, revenue per customer, and orders per customer.
- **`05 Promotions` (5):** orders with a promo, promo usage rate, AOV with and without a promo, and promo AOV lift.
- **`06 Customer Support` (6):** total and unresolved tickets, resolution rate, average resolution hours, average CSAT, and ticket rate per 100 orders.
- **`98 Filters` (2):** active filter count and tooltip label helpers.
- **`99 HTML` (34):** organized into `KPI Cards` (19), `Visuals` (9) for scorecards, tables, and ranked bar lists, and `Styles` (6) shared CSS helpers.

## Report pages

### Executive Overview

![Executive Overview](../assets/executive-overview.png)

- KPI row for platform revenue, delivered GMV, total orders, average order value, and take rate.
- Delivered GMV by month with a three-month moving average.
- Orders by status, GMV by city with share, and the top 10 restaurants.

### Operations & Delivery

![Operations & Delivery](../assets/operations-and-delivery.png)

- KPI row for cancellation rate, average delivery time, on-time rate, no-driver rate, and surge order rate.
- City scorecard with average time, late rate, delay, and cancellations.
- Orders by weekday, cancelled orders by reason, and average delivery time by city.

### Restaurant & Driver

![Restaurant & Driver](../assets/restaurant-and-driver.png)

- KPI row for active restaurants, cancellation rate, revenue per restaurant, active drivers, and restaurant rating.
- At-risk restaurants, GMV by cuisine, and active restaurants by city.
- On-time deliveries by vehicle type and a supply health card with restaurant rating, driver rating, and top-10 restaurant share.

### Customer Experience

![Customer Experience](../assets/customer-experience.png)

- KPI row for customers, repeat customer rate, revenue per customer, orders per customer, and payment success rate.
- CSAT by issue, tickets by priority, and delivered GMV by payment method.
- Promo effect, support card, total tickets by issue type, and delivered GMV by customer segment.

## Dashboard behavior

- Every page has a filter pane with date, city, cuisine, customer segment, and payment method slicers.
- The `Filters` button opens the pane. The `Clear Filter` button resets the page slicers.
- Bookmarks store pane visibility and filter state for the filter buttons.
- The report uses 84 visuals in total. 29 of them are HTML Content visuals for cards, scorecards, and ranked lists; the rest are native charts, shapes, slicers, and buttons.
- Monetary values are shown in Indian rupees (INR).
- Screenshots were captured at 1280 x 720 with the filter panes closed.

## Open and refresh

1. Install Power BI Desktop.
2. Clone the repository and open `data-analysis/swiftbite.pbip`.
3. Sign in to Databricks when prompted.
4. Select the project SQL warehouse. The model points at the warehouse used by the pipeline.
5. DirectQuery runs against `swiftbite.gold`; there is no imported data to refresh.

To use a different warehouse, update the `DatabricksMultiCloud.Catalogs` source in the table partitions inside `swiftbite.SemanticModel/definition/tables/`.

## Custom visual

The KPI cards, scorecards, and ranked bar tables use **HTML Content - STANDALONE VERSION** by Daniel Marsh-Patrick. The visual is bundled under `swiftbite.Report/CustomVisuals/`, so Power BI Desktop does not need to install it from AppSource.

The visual is licensed under the MIT License. See the upstream project at [dm-p/powerbi-visuals-html-content](https://github.com/dm-p/powerbi-visuals-html-content).

## Known limitations

- DirectQuery requires access to the Databricks SQL warehouse. Connection credentials are not stored in the repository.
- The data is synthetic and does not represent real customers, restaurants, drivers, or transactions.
- `dim_date` is orphaned in the model; the report uses the calculated `DateTable` instead.
- The report is designed for a 1280 x 720 canvas. Smaller screens use Power BI's scaling, but the screenshots target the desktop layout.
- The pipeline and report are run manually. There is no scheduled refresh or deployment pipeline.
