package retailpulse.mapper;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.commons.csv.CSVRecord;

import retailpulse.utils.CsvParser;

import java.io.IOException;

public class OrderMapper
        extends Mapper<LongWritable, Text, Text, IntWritable> {

    private final IntWritable one = new IntWritable(1);

    @Override
    protected void map(
            LongWritable key,
            Text value,
            Context context
    ) throws IOException, InterruptedException {

        CSVRecord record = CsvParser.parse(value.toString());

        if (record == null) {
            return;
        }

        String orderId = CsvParser.getOrderId(record);

        context.write(new Text(orderId), one);
    }
}