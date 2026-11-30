package retailpulse.utils;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;

import java.io.Reader;
import java.io.Writer;

import java.math.BigDecimal;
import java.math.RoundingMode;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.charset.StandardCharsets;

import java.util.Map;
import java.util.LinkedHashMap;

public class MetricsValidator {

    public static void main(String[] args) throws Exception {

        if (args.length != 3) {
            System.err.println(
                "Usage: MetricsValidator <partition> <metrics> <output>"
            );
            System.exit(1);
        }

        // Read Member 1 report
        JsonObject partition = readJson(args[0]);

        // Read Hadoop batch results
        JsonObject metrics = readJson(args[1]);

        JsonObject summary = metrics.getAsJsonObject("summary");

        // Expected values
        BigDecimal expectedRevenue = partition
                .get("historical_revenue_brl")
                .getAsBigDecimal();

        BigDecimal expectedItems = partition
                .get("historical_rows")
                .getAsBigDecimal();

        BigDecimal expectedOrders = partition
                .get("historical_orders")
                .getAsBigDecimal();

        BigDecimal expectedAov = expectedRevenue.divide(
                expectedOrders,
                2,
                RoundingMode.HALF_UP
        );

        // Actual values
        BigDecimal actualRevenue = summary
                .get("total_revenue")
                .getAsBigDecimal();

        BigDecimal actualItems = summary
                .get("items_sold")
                .getAsBigDecimal();

        BigDecimal actualOrders = summary
                .get("total_orders")
                .getAsBigDecimal();

        BigDecimal actualAov = summary
                .get("average_order_value")
                .getAsBigDecimal();

        // Calculate aggregation totals
        BigDecimal monthlyTotal = sumRevenue(
                metrics.getAsJsonObject("monthly_revenue")
        );

        BigDecimal categoryTotal = sumRevenue(
                metrics.getAsJsonObject("category_revenue")
        );

        BigDecimal regionalTotal = sumRevenue(
                metrics.getAsJsonObject("regional_revenue")
        );

        Map<String, Boolean> checks = new LinkedHashMap<>();

        System.out.println("==============================");
        System.out.println("RetailPulse Batch Validation");
        System.out.println("==============================");

        // Validate summary
        checks.put("total_revenue", validate(
                "Total Revenue",
                expectedRevenue,
                actualRevenue
        ));

        checks.put("items_sold", validate(
                "Items Sold",
                expectedItems,
                actualItems
        ));

        checks.put("total_orders", validate(
                "Total Orders",
                expectedOrders,
                actualOrders
        ));

        checks.put("average_order_value", validate(
                "Average Order Value",
                expectedAov,
                actualAov
        ));

        // Validate aggregation consistency
        checks.put("monthly_revenue", validate(
                "Monthly Revenue",
                expectedRevenue,
                monthlyTotal
        ));

        checks.put("category_revenue", validate(
                "Category Revenue",
                expectedRevenue,
                categoryTotal
        ));

        checks.put("regional_revenue", validate(
                "Regional Revenue",
                expectedRevenue,
                regionalTotal
        ));

        boolean passed = !checks.containsValue(false);

        // Generate validation report
        Map<String, Object> report = new LinkedHashMap<>();

        report.put("status", passed ? "PASS" : "FAIL");
        report.put("source", "Hadoop MapReduce");
        report.put("data_scope", "historical");

        report.put("expected_revenue", expectedRevenue);
        report.put("actual_revenue", actualRevenue);

        report.put("expected_items", expectedItems);
        report.put("actual_items", actualItems);

        report.put("expected_orders", expectedOrders);
        report.put("actual_orders", actualOrders);

        report.put("expected_aov", expectedAov);
        report.put("actual_aov", actualAov);

        report.put("checks", checks);

        Gson gson = new GsonBuilder()
                .setPrettyPrinting()
                .create();

        try (Writer writer = Files.newBufferedWriter(
                Paths.get(args[2]),
                StandardCharsets.UTF_8)) {

            gson.toJson(report, writer);
        }

        System.out.println("==============================");
        System.out.println(
                "Validation Status: " + (passed ? "PASS" : "FAIL")
        );
        System.out.println("Report: " + args[2]);
        System.out.println("==============================");

        System.exit(passed ? 0 : 1);
    }

    // Read JSON file
    private static JsonObject readJson(String path)
            throws Exception {

        try (Reader reader = Files.newBufferedReader(
                Paths.get(path),
                StandardCharsets.UTF_8)) {

            return JsonParser.parseReader(reader)
                    .getAsJsonObject();
        }
    }

    // Calculate total revenue from aggregation
    private static BigDecimal sumRevenue(JsonObject data) {

        BigDecimal total = BigDecimal.ZERO;

        for (Map.Entry<String, JsonElement> entry
                : data.entrySet()) {

            total = total.add(
                    entry.getValue().getAsBigDecimal()
            );
        }

        return total;
    }

    // Compare expected and actual values
    private static boolean validate(
            String name,
            BigDecimal expected,
            BigDecimal actual
    ) {

        boolean passed = expected.compareTo(actual) == 0;

        System.out.println(name);
        System.out.println("Expected : " + expected.toPlainString());
        System.out.println("Actual   : " + actual.toPlainString());
        System.out.println("Status   : " + (passed ? "PASS" : "FAIL"));
        System.out.println();

        return passed;
    }
}