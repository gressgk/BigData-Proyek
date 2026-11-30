package retailpulse.utils;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.BufferedReader;
import java.io.BufferedWriter;

import java.math.BigDecimal;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.charset.StandardCharsets;

import java.util.Map;
import java.util.LinkedHashMap;
import java.util.TreeMap;

public class MetricsExporter {

    public static void main(String[] args) throws Exception {

        if (args.length != 3) {
            System.err.println(
                "Usage: MetricsExporter <sales> <orders> <output>"
            );
            System.exit(1);
        }

        String salesFile = args[0];
        String ordersFile = args[1];
        String outputFile = args[2];

        Map<String, Object> summary = new LinkedHashMap<>();

        Map<String, BigDecimal> monthlyRevenue = new TreeMap<>();
        Map<String, BigDecimal> categoryRevenue = new TreeMap<>();
        Map<String, BigDecimal> regionalRevenue = new TreeMap<>();

        // Read MapReduce sales output
        try (BufferedReader reader = Files.newBufferedReader(
                Paths.get(salesFile),
                StandardCharsets.UTF_8)) {

            String line;

            while ((line = reader.readLine()) != null) {

                String[] parts = line.split("\t", 2);

                if (parts.length != 2) {
                    throw new IllegalArgumentException(
                            "Invalid sales output: " + line
                    );
                }

                String key = parts[0];
                long value = Long.parseLong(parts[1]);

                BigDecimal revenue = BigDecimal.valueOf(value, 2);

                if (key.equals("total_revenue")) {

                    summary.put("total_revenue", revenue);

                } else if (key.equals("items_sold")) {

                    summary.put("items_sold", value);

                } else if (key.startsWith("monthly_revenue:")) {

                    String month = key.substring(
                            "monthly_revenue:".length()
                    );

                    monthlyRevenue.put(month, revenue);

                } else if (key.startsWith("category_revenue:")) {

                    String category = key.substring(
                            "category_revenue:".length()
                    );

                    categoryRevenue.put(category, revenue);

                } else if (key.startsWith("regional_revenue:")) {

                    String state = key.substring(
                            "regional_revenue:".length()
                    );

                    regionalRevenue.put(state, revenue);
                }
            }
        }

        // Read order summary
        try (BufferedReader reader = Files.newBufferedReader(
                Paths.get(ordersFile),
                StandardCharsets.UTF_8)) {

            String line;

            while ((line = reader.readLine()) != null) {

                String[] parts = line.split("\t", 2);

                if (parts.length != 2) {
                    throw new IllegalArgumentException(
                            "Invalid order output: " + line
                    );
                }

                if (parts[0].equals("total_orders")) {

                    summary.put(
                            "total_orders",
                            Long.parseLong(parts[1])
                    );

                } else if (parts[0].equals("average_order_value")) {

                    summary.put(
                            "average_order_value",
                            new BigDecimal(parts[1])
                    );
                }
            }
        }

        // Ensure required metrics exist
        String[] requiredMetrics = {
                "total_revenue",
                "items_sold",
                "total_orders",
                "average_order_value"
        };

        for (String metric : requiredMetrics) {
            if (!summary.containsKey(metric)) {
                throw new IllegalStateException(
                        "Missing metric: " + metric
                );
            }
        }

        // Create final JSON structure
        Map<String, Object> result = new LinkedHashMap<>();

        result.put("source", "Hadoop MapReduce");
        result.put("data_scope", "historical");
        result.put("currency", "BRL");

        result.put("summary", summary);
        result.put("monthly_revenue", monthlyRevenue);
        result.put("category_revenue", categoryRevenue);
        result.put("regional_revenue", regionalRevenue);

        // Export to JSON
        Gson gson = new GsonBuilder()
                .setPrettyPrinting()
                .create();

        try (BufferedWriter writer = Files.newBufferedWriter(
                Paths.get(outputFile),
                StandardCharsets.UTF_8)) {

            gson.toJson(result, writer);
        }

        System.out.println("JSON export completed!");
        System.out.println("Output: " + outputFile);
    }
}