using Lamina.WebApi.Middleware;
using Lamina.Storage.Core;
using System.Xml.Linq;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc.Controllers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Moq;

namespace Lamina.WebApi.Tests;

public class S3ExceptionHandlingMiddlewareTests
{
    [Theory]
    [InlineData("GET")]
    [InlineData("HEAD")]
    public async Task StorageOverload_ReturnsRetryableSlowDown_NotInternalError(string method)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddControllers().AddXmlSerializerFormatters();
        await using var provider = services.BuildServiceProvider();
        var context = new DefaultHttpContext { RequestServices = provider };
        context.Request.Method = method;
        context.Request.Path = "/bucket";
        context.Request.Headers.Accept = "application/json";
        context.Items["S3RequestId"] = "test-request";
        context.Response.Body = new MemoryStream();
        var middleware = new S3ExceptionHandlingMiddleware(
            _ => throw new StorageOverloadedException("Private storage queue /private/storage is full"),
            NullLogger<S3ExceptionHandlingMiddleware>.Instance);

        await middleware.InvokeAsync(context);

        Assert.Equal(StatusCodes.Status503ServiceUnavailable, context.Response.StatusCode);
        Assert.Equal("1", context.Response.Headers.RetryAfter.ToString());
        context.Response.Body.Position = 0;
        var body = await new StreamReader(context.Response.Body).ReadToEndAsync();
        if (method == "HEAD") Assert.Empty(body);
        else
        {
            var xml = XDocument.Parse(body);
            Assert.Equal("SlowDown", xml.Descendants().Single(e => e.Name.LocalName == "Code").Value);
            Assert.Equal("test-request", xml.Descendants().Single(e => e.Name.LocalName == "RequestId").Value);
            Assert.DoesNotContain("/private/storage", body);
        }
    }

    [Fact]
    public async Task RequestScope_IsStructuredAndPrintableForConsoleDiagnostics()
    {
        var logger = new Mock<ILogger<S3ResponseHeadersMiddleware>>();
        var context = new DefaultHttpContext();
        context.Request.Method = "PUT";
        context.Request.QueryString = new QueryString("?uploadId=upload-123&partNumber=2&unrelated=excluded-value");
        context.Request.Headers["x-amz-copy-source"] = "/bucket/source";
        context.SetEndpoint(new Endpoint(_ => Task.CompletedTask,
            new EndpointMetadataCollection(new ControllerActionDescriptor { ActionName = "UploadPart" }), "UploadPart"));
        var middleware = new S3ResponseHeadersMiddleware(_ => Task.CompletedTask, logger.Object);

        await middleware.InvokeAsync(context);

        var scope = logger.Invocations.Single(i => i.Method.Name == "BeginScope").Arguments[0];
        Assert.NotNull(scope);
        var fields = Assert.IsAssignableFrom<IEnumerable<KeyValuePair<string, object>>>(scope).ToDictionary();
        Assert.Equal(context.Items["S3RequestId"], fields["S3RequestId"]);
        Assert.Equal("UploadPartCopy", fields["S3Operation"]);
        Assert.Equal("upload-123", fields["UploadId"]);
        Assert.Contains("UploadId=upload-123", scope.ToString());
        Assert.Contains("PartNumber=2", scope.ToString());
        Assert.DoesNotContain("excluded-value", scope.ToString());
    }

    [Fact]
    public async Task ClientCancellation_IsNotReportedAsServerFailure()
    {
        var error = new OperationCanceledException();
        var middleware = new S3ExceptionHandlingMiddleware(_ => throw error,
            NullLogger<S3ExceptionHandlingMiddleware>.Instance);
        var actual = await Assert.ThrowsAsync<OperationCanceledException>(() => middleware.InvokeAsync(new DefaultHttpContext()));
        Assert.Same(error, actual);
    }

    [Theory]
    [InlineData(400)]
    [InlineData(413)]
    public async Task BadHttpRequest_PreservesTransportStatus(int status)
    {
        var error = new BadHttpRequestException("Invalid request body", status);
        var middleware = new S3ExceptionHandlingMiddleware(_ => throw error,
            NullLogger<S3ExceptionHandlingMiddleware>.Instance);
        var actual = await Assert.ThrowsAsync<BadHttpRequestException>(() => middleware.InvokeAsync(new DefaultHttpContext()));
        Assert.Same(error, actual);
        Assert.Equal(status, actual.StatusCode);
    }
}
