using System.Collections.Immutable;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using Akka.Discovery.KubernetesApi;

namespace Lamina.Coordination.Cluster.Tests;

/// <summary>
/// Akka.Discovery.KubernetesApi is compiled against one KubernetesClient; a newer major version
/// builds fine but its pod listing then fails at run time (MissingMethodException), so replicas in
/// Kubernetes never form a cluster. Every member it references must exist in the client we ship.
/// </summary>
public sealed class KubernetesClientCompatibilityTests
{
    [Fact]
    public void EveryKubernetesClientMemberUsedByAkkaDiscoveryExists()
    {
        var discovery = typeof(KubernetesApiServiceDiscovery).Assembly.Location;
        var client = typeof(k8s.Kubernetes).Assembly.Location;

        var (referenced, missing) = Compare(discovery, client);

        Assert.NotEmpty(referenced);
        Assert.Empty(missing);
    }

    private static (List<string> Referenced, List<string> Missing) Compare(string consumerPath, string clientPath)
    {
        using var consumerPe = new PEReader(File.OpenRead(consumerPath));
        using var clientPe = new PEReader(File.OpenRead(clientPath));
        var consumer = consumerPe.GetMetadataReader();
        var client = clientPe.GetMetadataReader();

        var clientNames = new Names();
        var available = new HashSet<string>(StringComparer.Ordinal);
        foreach (var handle in client.TypeDefinitions)
        {
            var type = client.GetTypeDefinition(handle);
            var name = clientNames.GetTypeFromDefinition(client, handle, 0);
            available.Add(name);
            foreach (var method in type.GetMethods().Select(client.GetMethodDefinition))
            {
                var signature = method.DecodeSignature(clientNames, null);
                available.Add($"{name}::{client.GetString(method.Name)}({string.Join(",", signature.ParameterTypes)})->{signature.ReturnType}");
            }
            foreach (var field in type.GetFields().Select(client.GetFieldDefinition))
                available.Add($"{name}::{client.GetString(field.Name)}:{field.DecodeSignature(clientNames, null)}");
        }

        var consumerNames = new Names();
        var referenced = new List<string>();
        foreach (var handle in consumer.TypeReferences)
        {
            var name = consumerNames.GetTypeFromReference(consumer, handle, 0);
            if (name.StartsWith("k8s", StringComparison.Ordinal)) referenced.Add(name);
        }
        foreach (var reference in consumer.MemberReferences.Select(consumer.GetMemberReference))
        {
            var owner = reference.Parent.Kind switch
            {
                HandleKind.TypeReference => consumerNames.GetTypeFromReference(consumer, (TypeReferenceHandle)reference.Parent, 0),
                HandleKind.TypeSpecification => consumer.GetTypeSpecification((TypeSpecificationHandle)reference.Parent)
                    .DecodeSignature(consumerNames, null),
                _ => string.Empty
            };
            if (owner.Contains('<')) owner = owner[..owner.IndexOf('<')];
            if (!owner.StartsWith("k8s", StringComparison.Ordinal)) continue;
            referenced.Add(reference.GetKind() == MemberReferenceKind.Method
                ? Method(consumer, consumerNames, owner, reference)
                : $"{owner}::{consumer.GetString(reference.Name)}:{reference.DecodeFieldSignature(consumerNames, null)}");
        }
        return (referenced, referenced.Where(name => !available.Contains(name)).ToList());
    }

    private static string Method(MetadataReader reader, Names names, string owner, MemberReference reference)
    {
        var signature = reference.DecodeMethodSignature(names, null);
        return $"{owner}::{reader.GetString(reference.Name)}({string.Join(",", signature.ParameterTypes)})->{signature.ReturnType}";
    }

    /// <summary>Type names as written in signatures, comparable across assemblies.</summary>
    private sealed class Names : ISignatureTypeProvider<string, object?>
    {
        public string GetArrayType(string element, ArrayShape shape) => element + "[" + new string(',', shape.Rank - 1) + "]";
        public string GetByReferenceType(string element) => element + "&";
        public string GetFunctionPointerType(MethodSignature<string> signature) => "fnptr";
        public string GetGenericInstantiation(string generic, ImmutableArray<string> arguments) => generic + "<" + string.Join(",", arguments) + ">";
        public string GetGenericMethodParameter(object? context, int index) => "!!" + index;
        public string GetGenericTypeParameter(object? context, int index) => "!" + index;
        public string GetModifiedType(string modifier, string unmodified, bool isRequired) => unmodified;
        public string GetPinnedType(string element) => element;
        public string GetPointerType(string element) => element + "*";
        public string GetPrimitiveType(PrimitiveTypeCode code) => code.ToString();
        public string GetSZArrayType(string element) => element + "[]";

        public string GetTypeFromDefinition(MetadataReader metadata, TypeDefinitionHandle handle, byte kind)
        {
            var type = metadata.GetTypeDefinition(handle);
            var declaring = type.GetDeclaringType();
            return (declaring.IsNil ? metadata.GetString(type.Namespace) + "." : GetTypeFromDefinition(metadata, declaring, 0) + "+")
                   + metadata.GetString(type.Name);
        }

        public string GetTypeFromReference(MetadataReader metadata, TypeReferenceHandle handle, byte kind)
        {
            var type = metadata.GetTypeReference(handle);
            return (type.ResolutionScope.Kind == HandleKind.TypeReference
                       ? GetTypeFromReference(metadata, (TypeReferenceHandle)type.ResolutionScope, 0) + "+"
                       : metadata.GetString(type.Namespace) + ".")
                   + metadata.GetString(type.Name);
        }

        public string GetTypeFromSpecification(MetadataReader metadata, object? context, TypeSpecificationHandle handle, byte kind) =>
            metadata.GetTypeSpecification(handle).DecodeSignature(this, context);
    }
}
