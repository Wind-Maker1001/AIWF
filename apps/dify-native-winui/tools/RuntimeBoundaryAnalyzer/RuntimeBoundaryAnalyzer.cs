using System;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace AIWF.Native.Analyzers;

[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class RuntimeBoundaryAnalyzer : DiagnosticAnalyzer
{
    public const string DiagnosticId = "AIWF001";

    private static readonly DiagnosticDescriptor Rule = new(
        DiagnosticId,
        "Desktop runtime transport leaked outside the facade adapter",
        "'{0}' is runtime transport detail and may only be used by the desktop facade adapter",
        "Architecture",
        DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "UI and business coordinators must depend only on IDesktopRuntimeFacade product operations.");

    private static readonly ImmutableHashSet<string> ForbiddenTypes = ImmutableHashSet.Create(
        StringComparer.Ordinal,
        "System.Net.Http.HttpClient",
        "System.Net.Http.HttpRequestMessage",
        "AIWF.Native.Runtime.RuntimeEndpointSet",
        "AIWF.Native.Runtime.GovernanceBridgeClient",
        "AIWF.Native.Runtime.WorkflowRunnerAdapter");

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics => ImmutableArray.Create(Rule);

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterSyntaxNodeAction(AnalyzeTypeReference, SyntaxKind.IdentifierName, SyntaxKind.QualifiedName);
        context.RegisterSyntaxNodeAction(AnalyzeStringLiteral, SyntaxKind.StringLiteralExpression);
    }

    private static void AnalyzeTypeReference(SyntaxNodeAnalysisContext context)
    {
        if (IsAllowedAdapter(context))
        {
            return;
        }

        var symbol = context.SemanticModel.GetSymbolInfo(context.Node, context.CancellationToken).Symbol;
        var type = symbol switch
        {
            INamedTypeSymbol namedType => namedType,
            IAliasSymbol alias when alias.Target is INamedTypeSymbol aliasedType => aliasedType,
            _ => null,
        };
        if (type is null)
        {
            return;
        }

        var name = type.OriginalDefinition.ToDisplayString(SymbolDisplayFormat.CSharpErrorMessageFormat);
        if (ForbiddenTypes.Contains(name))
        {
            context.ReportDiagnostic(Diagnostic.Create(Rule, context.Node.GetLocation(), name));
        }
    }

    private static void AnalyzeStringLiteral(SyntaxNodeAnalysisContext context)
    {
        if (IsAllowedAdapter(context) || context.Node is not LiteralExpressionSyntax literal)
        {
            return;
        }

        var value = literal.Token.ValueText;
        if (value.IndexOf("18080", StringComparison.Ordinal) >= 0
            || value.IndexOf("18081", StringComparison.Ordinal) >= 0
            || value.IndexOf("18082", StringComparison.Ordinal) >= 0
            || value.StartsWith("/operators/", StringComparison.Ordinal)
            || value.StartsWith("/governance/", StringComparison.Ordinal)
            || value.StartsWith("/api/v1/", StringComparison.Ordinal))
        {
            context.ReportDiagnostic(Diagnostic.Create(Rule, context.Node.GetLocation(), value));
        }
    }

    private static bool IsAllowedAdapter(SyntaxNodeAnalysisContext context)
    {
        var symbol = context.SemanticModel.GetEnclosingSymbol(context.Node.SpanStart, context.CancellationToken);
        var type = symbol as INamedTypeSymbol ?? symbol?.ContainingType;
        var name = type?.ToDisplayString(SymbolDisplayFormat.CSharpErrorMessageFormat) ?? string.Empty;
        return name.StartsWith("AIWF.Native.Runtime.Generated.", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.DesktopRuntimeFacade", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.RuntimeSupervisor", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.RuntimeManifestLocator", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.RuntimeBundleManifest", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.RuntimeComponentManifest", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.RuntimeEndpointSet", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.GovernanceBridgeClient", StringComparison.Ordinal)
            || name.StartsWith("AIWF.Native.Runtime.WorkflowRunnerAdapter", StringComparison.Ordinal);
    }
}
