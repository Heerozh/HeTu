#if UNITY_EDITOR
// 托管剥离（IL2CPP 玩家包）的保留声明。编辑器里不剥离，这里只能查"声明写对了"，真正的验收是
// 剥离 Medium 的 IL2CPP 玩家包，见 HeTuLinkXmlGenerator 的注释。外部 dotnet 工程也编译本目录
// （ClientSDK/unity/CLAUDE.md），那边没有 UnityEditor，所以整个文件包在 UNITY_EDITOR 里。

using System.IO;
using System.Linq;
using System.Xml.Linq;
using HeTu;
using HeTu.Editor.Linker;
using NUnit.Framework;
using UnityEditor;
using UnityEditor.Build;
using UnityEngine.Scripting;

namespace Tests.HeTu
{
    [TestFixture]
    public sealed class StrippingPreserveTest
    {
        [Test]
        public void LinkXmlGenerator_IsPickedUpAsUnityLinkerProcessor()
        {
            CollectionAssert.Contains(
                TypeCache.GetTypesDerivedFrom<IUnityLinkerProcessor>().ToList(),
                typeof(HeTuLinkXmlGenerator));
        }

        [Test]
        public void GeneratedLinkXml_PreservesWholeMessagePackAssembly()
        {
            var path =
                new HeTuLinkXmlGenerator().GenerateAdditionalLinkXmlFile(null, null);

            Assert.IsTrue(path != null && File.Exists(path), $"没有生成 link.xml：{path}");
            var assembly = XDocument.Load(path).Root?.Elements("assembly")
                .SingleOrDefault(e => (string)e.Attribute("fullname") == "MessagePack");
            Assert.IsNotNull(assembly, "link.xml 里没有 MessagePack 程序集");
            Assert.AreEqual("all", (string)assembly.Attribute("preserve"));
        }

        [Test]
        public void DictComponent_IsPreservedAtTypeLevel()
        {
            // 标在类型上才连默认构造函数一起保留；MessagePack v4 反序列化 DictComponent 前要
            // GetConstructor(Type.EmptyTypes)，标在成员上保不住它
            Assert.IsTrue(
                typeof(DictComponent).IsDefined(typeof(PreserveAttribute), false));
        }
    }
}
#endif
