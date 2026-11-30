package retailpulse.mapper;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.commons.csv.CSVRecord;

import retailpulse.utils.CsvParser;

import java.io.IOException;

public class SalesMapper
        extends Mapper<LongWritable, Text, Text, LongWritable> {

    private final Text revenueKey = new Text("total_revenue");
    private final Text itemsKey = new Text("items_sold");

    @Override
    protected void map(
            LongWritable key,
            Text value,
            Context context
    ) throws IOException, InterruptedException {

        CSVRecord record = CsvParser.parse(value.toString());

        if (record == null) {
            context.getCounter("DATA_QUALITY", "SKIPPED_ROWS")
                    .increment(1);
            return;
        }

        long price = CsvParser.getPriceInCents(record);

        // Total revenue
        context.write(revenueKey, new LongWritable(price));

        // Total items sold
        context.write(itemsKey, new LongWritable(1));

        context.getCounter("DATA_QUALITY", "VALID_ROWS")
                .increment(1);
    }
}