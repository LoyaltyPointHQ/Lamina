using System.Diagnostics.Metrics;
using System.Reflection;
using Lamina.WebApi.Controllers;
using Lamina.WebApi.Middleware;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc.Controllers;

namespace Lamina.WebApi.Tests;

[Collection("Prometheus contract")]
public sealed class S3RequestMetricsClassificationTests
{
    [Theory]
    [InlineData(StatusCodes.Status408RequestTimeout, "timeout")]
    [InlineData(StatusCodes.Status400BadRequest, "completed")]
    public async Task Body_read_timeout_is_distinct_from_a_malformed_request(int status, string outcome)
    {
        var context = CreateContext(nameof(S3ObjectsController.PutObject), HttpMethods.Put, typeof(S3ObjectsController));
        var tags = await ObserveCompletionAsync(context, status);
        Assert.Equal(outcome, tags["outcome"]);
        Assert.Equal("4xx", tags["status_class"]);
    }

    [Theory]
    [InlineData("?list-type=02", "ListObjectsV2")]
    [InlineData("?list-type=2&list-type=1", "ListObjectsV2")]
    [InlineData("?list-type=1&list-type=2", "ListObjects")]
    [InlineData("?list-type=0x2", "ListObjectsV2")]
    [InlineData("?list-type=invalid", "ListObjects")]
    public async Task List_label_follows_MVC_query_binding(string query, string operation)
    {
        var context = CreateContext(nameof(S3ObjectsController.ListObjects), HttpMethods.Get, typeof(S3ObjectsController));
        context.Request.QueryString = new(query);
        var tags = await ObserveCompletionAsync(context, StatusCodes.Status400BadRequest);
        Assert.Equal(operation, tags["operation"]);
    }

    [Theory]
    [InlineData(null, "PutObject", "UploadPart")]
    [InlineData("", "PutObject", "UploadPartCopy")]
    [InlineData("/source/key", "CopyObject", "UploadPartCopy")]
    public async Task Copy_labels_follow_each_controllers_header_presence_rule(string? copySource, string put, string part)
    {
        var putContext = CreateContext(nameof(S3ObjectsController.PutObject), HttpMethods.Put, typeof(S3ObjectsController));
        var partContext = CreateContext(nameof(S3MultipartController.UploadPart), HttpMethods.Put, typeof(S3MultipartController));
        if (copySource != null)
        {
            putContext.Request.Headers["x-amz-copy-source"] = copySource;
            partContext.Request.Headers["x-amz-copy-source"] = copySource;
        }

        Assert.Equal(put, (await ObserveCompletionAsync(putContext, StatusCodes.Status400BadRequest))["operation"]);
        Assert.Equal(part, (await ObserveCompletionAsync(partContext, StatusCodes.Status400BadRequest))["operation"]);
    }

    private static DefaultHttpContext CreateContext(string action, string method, Type controller)
    {
        var context = new DefaultHttpContext();
        context.Request.Method = method;
        context.SetEndpoint(new Endpoint(_ => Task.CompletedTask,
            new EndpointMetadataCollection(new ControllerActionDescriptor
            {
                ControllerTypeInfo = controller.GetTypeInfo(),
                ActionName = action
            }), "fixture"));
        return context;
    }

    private static async Task<Dictionary<string, object?>> ObserveCompletionAsync(DefaultHttpContext context, int status)
    {
        var completed = new List<Dictionary<string, object?>>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, current) =>
        {
            if (instrument.Meter.Name == "Lamina.S3" && instrument.Name == "s3.requests.completed")
                current.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) => completed.Add(tags.ToArray().ToDictionary()));
        listener.Start();

        var expected = new BadHttpRequestException("request rejected by the server", status);
        var middleware = new S3RequestMetricsMiddleware(_ => Task.FromException(expected), TimeProvider.System);
        Assert.Same(expected, await Assert.ThrowsAsync<BadHttpRequestException>(() => middleware.InvokeAsync(context)));
        return Assert.Single(completed);
    }
}
