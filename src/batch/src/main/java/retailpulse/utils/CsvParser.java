package retailpulse.utils;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.List;

public class CsvParser {

    public static CSVRecord parse(String line) throws IOException {

        // Skip empty lines and header
        if (line == null || line.trim().isEmpty()) {
            return null;
        }

        if (line.startsWith("order_id,")) {
            return null;
        }

        try (CSVParser parser = CSVParser.parse(
                line, CSVFormat.DEFAULT)) {

            List<CSVRecord> records = parser.getRecords();

            if (records.size() != 1) {
                return null;
            }

            CSVRecord record = records.get(0);

            // Validate number of columns
            if (record.size() != 15) {
                return null;
            }

            // Validate required fields
            if (record.get(0).trim().isEmpty()
                    || record.get(4).trim().isEmpty()
                    || record.get(6).trim().isEmpty()
                    || record.get(8).trim().isEmpty()) {
                return null;
            }

            // Only process delivered orders
            if (!record.get(13).equalsIgnoreCase("delivered")) {
                return null;
            }

            // Validate item ID and price
            try {
                int itemId = Integer.parseInt(record.get(1));

                if (itemId <= 0 || getPriceInCents(record) < 0) {
                    return null;
                }

            } catch (IllegalArgumentException | ArithmeticException e) {
                return null;
            }

            return record;
        }
    }

    public static String getOrderId(CSVRecord record) {
        return record.get(0);
    }

    public static String getCategory(CSVRecord record) {
        return record.get(4);
    }

    public static String getCustomerState(CSVRecord record) {
        return record.get(6);
    }

    public static String getSalesMonth(CSVRecord record) {
        return record.get(8);
    }

    public static long getPriceInCents(CSVRecord record) {

        return new BigDecimal(record.get(10))
                .movePointRight(2)
                .longValueExact();
    }
}