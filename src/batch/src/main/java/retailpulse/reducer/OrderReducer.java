package retailpulse.reducer;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class OrderReducer
        extends Reducer<Text, IntWritable, Text, NullWritable> {

    @Override
    protected void reduce(
            Text key,
            Iterable<IntWritable> values,
            Context context
    ) throws IOException, InterruptedException {

        // Count each unique order once
        context.getCounter("ORDER_METRICS", "TOTAL_ORDERS")
                .increment(1);

        // Store unique order ID
        context.write(key, NullWritable.get());
    }
}