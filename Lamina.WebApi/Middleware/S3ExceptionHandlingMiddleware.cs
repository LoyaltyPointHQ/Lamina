using Lamina.Core.Models;
using Lamina.Storage.Core;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Abstractions;
using Microsoft.AspNetCore.Routing;

namespace Lamina.WebApi.Middleware;

/// <summary>Infrastructure failures are not evidence that an S3 resource is missing.</summary>
public sealed class S3ExceptionHandlingMiddleware(RequestDelegate next, ILogger<S3ExceptionHandlingMiddleware> logger)
{
    public async Task InvokeAsync(HttpContext context)
    {
        try
        {
            await next(context);
        }
        catch (Exception exception) when (exception is not OperationCanceledException and not BadHttpRequestException && !context.Response.HasStarted)
        {
            var overloaded = exception is StorageOverloadedException;
            if (overloaded)
                logger.LogWarning("S3 storage admission rejected: {Method} {Path}, request {RequestId}",
                    context.Request.Method, context.Request.Path, context.Items["S3RequestId"]);
            else
                logger.LogError(exception,
                    "S3 request failed: {Method} {Path}, request {RequestId}, upload {UploadId}",
                    context.Request.Method, context.Request.Path, context.Items["S3RequestId"],
                    context.Request.Query["uploadId"].ToString());

            context.Response.Clear();
            var status = overloaded ? StatusCodes.Status503ServiceUnavailable : StatusCodes.Status500InternalServerError;
            if (overloaded) context.Response.Headers.RetryAfter = "1";
            if (HttpMethods.IsHead(context.Request.Method))
            {
                context.Response.StatusCode = status;
                context.Response.ContentType = "application/xml";
                return;
            }
            var result = new ObjectResult(new S3Error
            {
                Code = overloaded ? "SlowDown" : "InternalError",
                Message = overloaded ? "Please reduce your request rate." : "We encountered an internal error. Please try again.",
                Resource = context.Request.Path,
                RequestId = context.Items["S3RequestId"] as string ?? context.TraceIdentifier,
                HostId = context.TraceIdentifier
            })
            {
                StatusCode = status,
                ContentTypes = { "application/xml" }
            };
            await result.ExecuteResultAsync(new ActionContext(context, context.GetRouteData(), new ActionDescriptor()));
        }
    }
}
